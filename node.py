import asyncio
import hashlib
import json
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Callable, Iterator
from urllib.parse import urlparse, urlunparse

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
SEED_PEERS = {
    p.strip().rstrip("/")
    for p in os.getenv("IPFS_SEEDS", "").split(",")
    if p.strip()
}
USE_DB = bool(DATABASE_URL and psycopg)

BLOCKS_DIR = DATA_DIR / "blocks"
MANIFESTS_DIR = DATA_DIR / "manifests"
BLOCKS_DIR.mkdir(parents=True, exist_ok=True)
MANIFESTS_DIR.mkdir(parents=True, exist_ok=True)

KNOWN_PEERS: set[str] = set(SEED_PEERS)
PEER_LAST_OK: dict[str, float] = {}
SYNCED_PEERS: set[str] = set()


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

    parsed = urlparse(DATABASE_URL)
    dbname = parsed.path.lstrip("/")
    admin_url = urlunparse(parsed._replace(path="/postgres"))

    for _ in range(30):
        try:
            with psycopg.connect(admin_url, autocommit=True) as conn:
                row = conn.execute(
                    "SELECT 1 FROM pg_database WHERE datname = %s",
                    (dbname,),
                ).fetchone()
                if not row:
                    conn.execute(f'CREATE DATABASE "{dbname}"')
            break
        except Exception:
            time.sleep(1)

    with db_connect() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS blocks (
                cid TEXT PRIMARY KEY,
                data BYTEA NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS manifests (
                cid TEXT PRIMARY KEY,
                data JSONB NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS peers (
                node_url TEXT PRIMARY KEY,
                last_seen TIMESTAMP NOT NULL
            )
        """)


def block_path(cid: str) -> Path:
    return BLOCKS_DIR / f"{cid}.bin"


def manifest_path(cid: str) -> Path:
    return MANIFESTS_DIR / f"{cid}.json"


def has_block(cid: str) -> bool:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM blocks WHERE cid = %s",
                (cid,),
            ).fetchone()
            return row is not None
    return block_path(cid).is_file()


def save_block(cid: str, data: bytes) -> None:
    if USE_DB:
        with db_connect() as conn:
            conn.execute(
                """
                INSERT INTO blocks (cid, data)
                VALUES (%s, %s)
                ON CONFLICT (cid) DO NOTHING
                """,
                (cid, data),
            )
        return
    p = block_path(cid)
    if not p.exists():
        p.write_bytes(data)


def load_block(cid: str) -> bytes:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT data FROM blocks WHERE cid = %s",
                (cid,),
            ).fetchone()
            if row is None:
                raise KeyError(cid)
            return bytes(row[0])
    return block_path(cid).read_bytes()


def has_manifest(cid: str) -> bool:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM manifests WHERE cid = %s",
                (cid,),
            ).fetchone()
            return row is not None
    return manifest_path(cid).is_file()


def save_manifest(cid: str, manifest: dict) -> None:
    if USE_DB:
        with db_connect() as conn:
            conn.execute(
                """
                INSERT INTO manifests (cid, data)
                VALUES (%s, %s::jsonb)
                ON CONFLICT (cid) DO NOTHING
                """,
                (cid, json.dumps(manifest)),
            )
        return
    p = manifest_path(cid)
    if not p.exists():
        p.write_bytes(manifest_to_bytes(manifest))


def load_manifest(cid: str) -> dict:
    if USE_DB:
        with db_connect() as conn:
            row = conn.execute(
                "SELECT data FROM manifests WHERE cid = %s",
                (cid,),
            ).fetchone()
            if row is None:
                raise KeyError(cid)
            data = row[0]
            return data if isinstance(data, dict) else json.loads(data)
    return json.loads(manifest_path(cid).read_text(encoding="utf-8"))


def get_all_local_manifests() -> list[tuple[str, dict]]:
    if USE_DB:
        with db_connect() as conn:
            rows = conn.execute("SELECT cid, data FROM manifests").fetchall()
            result = []
            for cid, data in rows:
                manifest = data if isinstance(data, dict) else json.loads(data)
                result.append((cid, manifest))
            return result
    return [
        (p.stem, json.loads(p.read_text(encoding="utf-8")))
        for p in MANIFESTS_DIR.glob("*.json")
    ]


def get_all_local_blocks() -> list[tuple[str, bytes]]:
    if USE_DB:
        with db_connect() as conn:
            rows = conn.execute("SELECT cid, data FROM blocks").fetchall()
            return [(cid, bytes(data)) for cid, data in rows]
    return [(p.stem, p.read_bytes()) for p in BLOCKS_DIR.glob("*.bin")]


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


def add_known_peer(url: str) -> bool:
    url = url.strip().rstrip("/")
    if not url or url == NODE_URL:
        return False
    is_new = url not in KNOWN_PEERS
    KNOWN_PEERS.add(url)
    if USE_DB:
        try:
            with db_connect() as conn:
                conn.execute(
                    """
                    INSERT INTO peers (node_url, last_seen)
                    VALUES (%s, NOW())
                    ON CONFLICT (node_url) DO UPDATE SET last_seen = NOW()
                    """,
                    (url,),
                )
        except Exception:
            pass
    return is_new


def load_peers_from_db() -> None:
    if not USE_DB:
        return
    try:
        with db_connect() as conn:
            rows = conn.execute("SELECT node_url FROM peers").fetchall()
            for (url,) in rows:
                if url and url != NODE_URL:
                    KNOWN_PEERS.add(url.rstrip("/"))
    except Exception:
        pass


def get_active_peers() -> list[str]:
    now = time.time()
    active = []
    for peer in KNOWN_PEERS:
        if peer == NODE_URL:
            continue
        last = PEER_LAST_OK.get(peer)
        if last is None or now - last < 15:
            active.append(peer)
    return sorted(active)


async def register_self(peer: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.post(
                f"{peer}/peers/register",
                json={"node_url": NODE_URL},
            )
            if r.status_code == 200:
                PEER_LAST_OK[peer] = time.time()
                for p in r.json().get("peers", []):
                    add_known_peer(p)
                return True
    except httpx.HTTPError:
        pass
    return False


async def ping_peer(peer: str) -> bool:
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get(f"{peer}/peers")
            if r.status_code == 200:
                PEER_LAST_OK[peer] = time.time()
                for p in r.json().get("peers", []):
                    add_known_peer(p)
                return True
    except httpx.HTTPError:
        pass
    return False


async def sync_existing_to_peer(peer: str) -> bool:
    try:
        manifests = get_all_local_manifests()
        blocks = get_all_local_blocks()
        async with httpx.AsyncClient(timeout=15.0) as client:
            for cid, manifest in manifests:
                r = await client.put(f"{peer}/manifests/{cid}", json=manifest)
                if r.status_code >= 400:
                    return False
            for cid, data in blocks:
                r = await client.put(f"{peer}/blocks/{cid}", content=data)
                if r.status_code >= 400:
                    return False
        return True
    except Exception:
        return False


async def handle_new_peer(peer_url: str, is_new: bool) -> None:
    if peer_url not in SYNCED_PEERS:
        if await sync_existing_to_peer(peer_url):
            SYNCED_PEERS.add(peer_url)

    if is_new:
        for other in list(KNOWN_PEERS):
            if other in (NODE_URL, peer_url):
                continue
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    await client.post(
                        f"{other}/peers/register",
                        json={"node_url": peer_url},
                    )
            except httpx.HTTPError:
                pass


async def discovery_loop() -> None:
    while True:
        try:
            for peer in list(SEED_PEERS | KNOWN_PEERS):
                if peer == NODE_URL:
                    continue
                ok = await register_self(peer)
                if not ok:
                    ok = await ping_peer(peer)
                if ok and peer not in SYNCED_PEERS:
                    if await sync_existing_to_peer(peer):
                        SYNCED_PEERS.add(peer)
        except Exception:
            pass
        await asyncio.sleep(2)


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


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    load_peers_from_db()
    task = asyncio.create_task(discovery_loop())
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


@app.post("/peers/register")
async def register_peer(payload: dict):
    peer_url = str(payload.get("node_url", "")).strip().rstrip("/")
    if not peer_url or peer_url == NODE_URL:
        raise HTTPException(status_code=400, detail="invalid node_url")
    is_new = add_known_peer(peer_url)
    asyncio.create_task(handle_new_peer(peer_url, is_new))
    return {"ok": True, "peers": sorted(KNOWN_PEERS - {NODE_URL})}


@app.get("/peers")
async def get_peers():
    return {"node": NODE_URL, "peers": sorted(KNOWN_PEERS - {NODE_URL})}


@app.get("/health")
async def health():
    return {
        "status": "ok",
        "node": NODE_URL,
        "use_db": USE_DB,
        "peers": get_active_peers(),
    }