import asyncio
import hashlib
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, Iterator

import httpx
from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse, Response

try:
    import psycopg
except ImportError:
    psycopg = None

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "256"))
DATA_DIR = Path(os.getenv("IPFS_DATA_DIR", "./data"))
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
NODE_URL = os.getenv("NODE_URL", "http://localhost:8000").strip().rstrip("/")
STATIC_PEER = os.getenv("IPFS_PEER", "").strip().rstrip("/")
USE_DB = bool(DATABASE_URL and psycopg)

BLOCKS_DIR = DATA_DIR / "blocks"
MANIFESTS_DIR = DATA_DIR / "manifests"
BLOCKS_DIR.mkdir(parents=True, exist_ok=True)
MANIFESTS_DIR.mkdir(parents=True, exist_ok=True)

PEERS: set[str] = set()
KNOWN_PEERS: set[str] = set()

if STATIC_PEER:
    PEERS.add(STATIC_PEER)
    KNOWN_PEERS.add(STATIC_PEER)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def chunk_bytes(data: bytes, chunk_size: int | None = None) -> Iterator[bytes]:
    size = CHUNK_SIZE if chunk_size is None else chunk_size
    if size <= 0:
        raise ValueError("chunk_size must be positive")
    for i in range(0, len(data), size):
        yield data[i:i + size]


def manifest_to_bytes(manifest: dict) -> bytes:
    return json.dumps(
        manifest,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")


def compute_manifest_cid(manifest: dict) -> str:
    return sha256_hex(manifest_to_bytes(manifest))


def assemble_from_manifest(
    manifest: dict,
    get_block: Callable[[str], bytes],
) -> bytes:
    return b"".join(get_block(cid) for cid in manifest["chunks"])


def db_connect():
    return psycopg.connect(DATABASE_URL, autocommit=True)


def init_db():
    if not USE_DB:
        return
    for _ in range(30):
        try:
            with db_connect() as conn:
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS blocks (
                        node_url TEXT NOT NULL,
                        cid TEXT NOT NULL,
                        data BYTEA NOT NULL,
                        PRIMARY KEY (node_url, cid)
                    )
                """)
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS manifests (
                        node_url TEXT NOT NULL,
                        cid TEXT NOT NULL,
                        data JSONB NOT NULL,
                        PRIMARY KEY (node_url, cid)
                    )
                """)
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS nodes (
                        node_url TEXT PRIMARY KEY,
                        last_seen TIMESTAMP NOT NULL
                    )
                """)
            return
        except Exception:
            time.sleep(1)


def block_path(cid: str) -> Path:
    return BLOCKS_DIR / f"{cid}.bin"


def manifest_path(cid: str) -> Path:
    return MANIFESTS_DIR / f"{cid}.json"


def has_block(cid: str) -> bool:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM blocks WHERE node_url = %s AND cid = %s",
                (NODE_URL, cid),
            ).fetchone()
            return row is not None
    return block_path(cid).is_file()


def save_block(cid: str, data: bytes) -> None:
    if USE_DB:
        with db_connect() as conn:
            conn.execute(
                """
                INSERT INTO blocks (node_url, cid, data)
                VALUES (%s, %s, %s)
                ON CONFLICT (node_url, cid) DO NOTHING
                """,
                (NODE_URL, cid, data),
            )
        return
    p = block_path(cid)
    if not p.exists():
        p.write_bytes(data)


def load_block(cid: str) -> bytes:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT data FROM blocks WHERE node_url = %s AND cid = %s",
                (NODE_URL, cid),
            ).fetchone()
            if row is None:
                raise KeyError(cid)
            return bytes(row[0])
    return block_path(cid).read_bytes()


def has_manifest(cid: str) -> bool:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM manifests WHERE node_url = %s AND cid = %s",
                (NODE_URL, cid),
            ).fetchone()
            return row is not None
    return manifest_path(cid).is_file()


def save_manifest(cid: str, manifest: dict) -> None:
    if USE_DB:
        with db_connect() as conn:
            conn.execute(
                """
                INSERT INTO manifests (node_url, cid, data)
                VALUES (%s, %s, %s::jsonb)
                ON CONFLICT (node_url, cid) DO NOTHING
                """,
                (NODE_URL, cid, json.dumps(manifest)),
            )
        return
    p = manifest_path(cid)
    if not p.exists():
        p.write_bytes(manifest_to_bytes(manifest))


def load_manifest(cid: str) -> dict:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT data FROM manifests WHERE node_url = %s AND cid = %s",
                (NODE_URL, cid),
            ).fetchone()
            if row is None:
                raise KeyError(cid)
            data = row[0]
            return data if isinstance(data, dict) else json.loads(data)
    return json.loads(manifest_path(cid).read_text(encoding="utf-8"))


def store_file(data: bytes) -> tuple[str, dict]:
    chunks = []
    for chunk in chunk_bytes(data, CHUNK_SIZE):
        cid = sha256_hex(chunk)
        save_block(cid, chunk)
        chunks.append(cid)

    manifest = {
        "chunks": chunks,
        "size": len(data),
        "chunk_size": CHUNK_SIZE,
    }
    manifest_cid = compute_manifest_cid(manifest)
    save_manifest(manifest_cid, manifest)
    return manifest_cid, manifest


def get_active_peers() -> list[str]:
    peers = set(PEERS)
    if USE_DB:
        try:
            with db_connect() as conn:
                rows = conn.execute(
                    """
                    SELECT node_url FROM nodes
                    WHERE node_url <> %s
                      AND last_seen > NOW() - INTERVAL '10 seconds'
                    """,
                    (NODE_URL,),
                ).fetchall()
                for (url,) in rows:
                    peers.add(url.rstrip("/"))
        except Exception:
            pass
    return sorted(peers)


async def fetch_block_from_peer(cid: str) -> bytes:
    for peer in get_active_peers():
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                r = await client.get(
                    f"{peer}/blocks/{cid}",
                    headers={"X-No-Peer": "1"},
                )
                if r.status_code == 200:
                    data = r.content
                    save_block(cid, data)
                    return data
        except httpx.HTTPError:
            continue
    raise HTTPException(status_code=404, detail="block not found")


async def resolve_block(cid: str) -> bytes:
    if has_block(cid):
        return load_block(cid)
    return await fetch_block_from_peer(cid)


async def fetch_manifest_from_peer(cid: str) -> dict:
    for peer in get_active_peers():
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                r = await client.get(
                    f"{peer}/manifests/{cid}",
                    headers={"X-No-Peer": "1"},
                )
                if r.status_code == 200:
                    manifest = r.json()
                    save_manifest(cid, manifest)
                    return manifest
        except httpx.HTTPError:
            continue
    raise HTTPException(status_code=404, detail="manifest not found")


async def resolve_manifest(cid: str) -> dict:
    if has_manifest(cid):
        return load_manifest(cid)
    return await fetch_manifest_from_peer(cid)


async def push_block_to_peer(peer: str, cid: str, data: bytes) -> None:
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.put(f"{peer}/blocks/{cid}", content=data)
    except httpx.HTTPError:
        pass


async def push_manifest_to_peer(peer: str, cid: str, manifest: dict) -> None:
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.put(f"{peer}/manifests/{cid}", json=manifest)
    except httpx.HTTPError:
        pass


async def replicate_file_to_peers(
    manifest_cid: str,
    manifest: dict,
    block_data: dict[str, bytes],
) -> None:
    for peer in get_active_peers():
        await push_manifest_to_peer(peer, manifest_cid, manifest)
        for cid, data in block_data.items():
            await push_block_to_peer(peer, cid, data)


async def sync_existing_to_peer(peer: str) -> None:
    try:
        if USE_DB:
            with db_connect() as conn:
                m_rows = conn.execute(
                    "SELECT cid, data FROM manifests WHERE node_url = %s",
                    (NODE_URL,),
                ).fetchall()
                b_rows = conn.execute(
                    "SELECT cid, data FROM blocks WHERE node_url = %s",
                    (NODE_URL,),
                ).fetchall()
                manifests = [
                    (cid, data if isinstance(data, dict) else json.loads(data))
                    for cid, data in m_rows
                ]
                blocks = [(cid, bytes(data)) for cid, data in b_rows]
        else:
            manifests = [
                (p.stem, json.loads(p.read_text(encoding="utf-8")))
                for p in MANIFESTS_DIR.glob("*.json")
            ]
            blocks = [
                (p.stem, p.read_bytes())
                for p in BLOCKS_DIR.glob("*.bin")
            ]

        for cid, manifest in manifests:
            await push_manifest_to_peer(peer, cid, manifest)
        for cid, data in blocks:
            await push_block_to_peer(peer, cid, data)
    except Exception:
        pass


async def heartbeat_loop():
    while True:
        try:
            if USE_DB:
                with db_connect() as conn:
                    conn.execute(
                        """
                        INSERT INTO nodes (node_url, last_seen)
                        VALUES (%s, NOW())
                        ON CONFLICT (node_url) DO UPDATE SET last_seen = NOW()
                        """,
                        (NODE_URL,),
                    )
                active = set(get_active_peers())
                PEERS.clear()
                PEERS.update(active)
                new_peers = active - KNOWN_PEERS
                for peer in new_peers:
                    KNOWN_PEERS.add(peer)
                    await sync_existing_to_peer(peer)
        except Exception:
            pass
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    task = asyncio.create_task(heartbeat_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="ipfs-node", version="1.0.0", lifespan=lifespan)


@app.put("/files")
async def put_file(request: Request, file: UploadFile = File(...)):
    data = await file.read()
    manifest_cid, manifest = store_file(data)

    if not request.headers.get("X-No-Replicate"):
        block_data = {cid: load_block(cid) for cid in manifest["chunks"]}
        await replicate_file_to_peers(manifest_cid, manifest, block_data)

    return {
        "cid": manifest_cid,
        "chunks": len(manifest["chunks"]),
        "size": manifest["size"],
    }


@app.get("/files/{cid}")
async def get_file(cid: str):
    manifest = await resolve_manifest(cid)
    parts = [await resolve_block(chunk_cid) for chunk_cid in manifest["chunks"]]
    return Response(content=b"".join(parts), media_type="application/octet-stream")


@app.get("/manifests/{cid}")
async def get_manifest(cid: str, request: Request):
    if has_manifest(cid):
        return JSONResponse(load_manifest(cid))
    if request.headers.get("X-No-Peer"):
        raise HTTPException(status_code=404, detail="manifest not found")
    return JSONResponse(await fetch_manifest_from_peer(cid))


@app.put("/manifests/{cid}")
async def put_manifest(cid: str, manifest: dict):
    save_manifest(cid, manifest)
    return {"ok": True}


@app.get("/blocks/{cid}")
async def get_block(cid: str, request: Request):
    if has_block(cid):
        return Response(content=load_block(cid), media_type="application/octet-stream")
    if request.headers.get("X-No-Peer"):
        raise HTTPException(status_code=404, detail="block not found")
    return Response(content=await fetch_block_from_peer(cid), media_type="application/octet-stream")


@app.put("/blocks/{cid}")
async def put_block(cid: str, request: Request):
    data = await request.body()
    save_block(cid, data)
    return {"ok": True}


@app.get("/peers")
async def get_peers():
    return {"node": NODE_URL, "peers": get_active_peers()}


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "node": NODE_URL,
        "use_db": USE_DB,
        "peers": get_active_peers(),
    }