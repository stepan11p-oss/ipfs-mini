import subprocess
import time

import httpx
import pytest

import node

NODE1 = "http://localhost:8001"
NODE2 = "http://localhost:8002"


def test_chunk_bytes():
    data = b"abcdefghij"
    chunks = list(node.chunk_bytes(data, 3))
    assert chunks == [b"abc", b"def", b"ghi", b"j"]
    assert b"".join(chunks) == data


def test_sha256_cid():
    assert (
        node.sha256_hex(b"hello")
        == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    )


def test_manifest_cid():
    m1 = {"chunks": ["a", "b"], "size": 2, "chunk_size": 1}
    m2 = {"size": 2, "chunk_size": 1, "chunks": ["a", "b"]}
    assert node.compute_manifest_cid(m1) == node.compute_manifest_cid(m2)


def test_assemble_from_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(node, "BLOCKS_DIR", tmp_path / "blocks")
    monkeypatch.setattr(node, "MANIFESTS_DIR", tmp_path / "manifests")
    node.BLOCKS_DIR.mkdir()
    node.MANIFESTS_DIR.mkdir()
    monkeypatch.setattr(node, "CHUNK_SIZE", 4)

    data = b"hello world"
    manifest_cid, manifest = node.store_file(data)

    assembled = node.assemble_from_manifest(
        manifest,
        lambda cid: node.block_path(cid).read_bytes(),
    )
    assert assembled == data
    assert node.compute_manifest_cid(manifest) == manifest_cid


def test_integration_replication():
    subprocess.run(
        ["docker", "compose", "up", "-d", "--build"],
        check=True,
    )

    for _ in range(60):
        try:
            if (
                httpx.get(f"{NODE1}/health", timeout=1).status_code == 200
                and httpx.get(f"{NODE2}/health", timeout=1).status_code == 200
            ):
                break
        except Exception:
            pass
        time.sleep(1)
    else:
        pytest.fail("Nodes did not start")

    payload = b"replication-test-" * 50

    try:
        r = httpx.put(
            f"{NODE1}/files",
            files={"file": ("test.bin", payload, "application/octet-stream")},
            timeout=30,
        )
        r.raise_for_status()
        cid = r.json()["cid"]

        time.sleep(1)

        subprocess.run(
            ["docker", "compose", "stop", "node1"],
            check=True,
        )

        r2 = httpx.get(f"{NODE2}/files/{cid}", timeout=30)
        assert r2.status_code == 200
        assert r2.content == payload
    finally:
        subprocess.run(
            ["docker", "compose", "up", "-d", "node1"],
            check=True,
        )