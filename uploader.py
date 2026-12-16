import datetime
import os
import random

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import Response

app = FastAPI(title="uploader", version="1.0.0")

NODE_URL = os.getenv("IPFS_NODE_URL", "http://node1:8000").rstrip("/")


def generate_svg() -> bytes:
    width, height = 400, 240
    shapes = []
    for _ in range(30):
        x = random.randint(0, width)
        y = random.randint(0, height)
        r = random.randint(10, 70)
        color = f"#{random.randint(0, 0xFFFFFF):06x}"
        shapes.append(
            f'<circle cx="{x}" cy="{y}" r="{r}" '
            f'fill="{color}" fill-opacity="0.5"/>'
        )

    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    svg = (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}">'
        f'<rect width="100%" height="100%" fill="#ffffff"/>'
        f'{"".join(shapes)}'
        f'<text x="10" y="{height - 10}" font-size="12" fill="#000">{now}</text>'
        f"</svg>"
    )
    return svg.encode("utf-8")


@app.post("/upload")
async def upload():
    data = generate_svg()
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            r = await client.put(
                f"{NODE_URL}/files",
                files={"file": ("generated.svg", data, "image/svg+xml")},
            )
            r.raise_for_status()
            return r.json()
    except httpx.HTTPError as e:
        raise HTTPException(status_code=502, detail=str(e))


@app.get("/preview")
async def preview():
    return Response(content=generate_svg(), media_type="image/svg+xml")


@app.get("/health")
async def health():
    return {"status": "ok", "node_url": NODE_URL}