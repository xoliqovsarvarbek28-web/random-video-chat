from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict, List

app = FastAPI()

queues: Dict[str, List[WebSocket]] = {
    "uz": [],
    "ru": [],
    "us": []
}

pairs = {}

@app.websocket("/ws/{region}")
async def websocket_endpoint(ws: WebSocket, region: str):
    await ws.accept()

    if queues[region]:
        partner = queues[region].pop(0)
        pairs[ws] = partner
        pairs[partner] = ws

        await ws.send_json({"type": "matched"})
        await partner.send_json({"type": "matched"})
    else:
        queues[region].append(ws)

    try:
        while True:
            data = await ws.receive_text()
            if ws in pairs:
                await pairs[ws].send_text(data)
    except WebSocketDisconnect:
        if ws in pairs:
            partner = pairs.pop(ws)
            pairs.pop(partner, None)
            await partner.close()
