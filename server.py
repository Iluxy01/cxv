"""
Chess WebSocket relay server.
Rooms have exactly 2 slots: white (first to join) and black (second).
The server does NOT validate chess rules — it just relays moves.
"""

import json
import logging
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("chess")

app = FastAPI(title="Chess Server")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# rooms[room_id] = {"white": WebSocket | None, "black": WebSocket | None}
rooms: dict = {}


async def safe_send(ws: WebSocket, data: dict):
    """Send JSON, ignore errors if socket already closed."""
    try:
        await ws.send_json(data)
    except Exception:
        pass


@app.get("/")
def healthcheck():
    return {"status": "ok", "rooms": len(rooms)}


@app.websocket("/ws/{room_id}")
async def ws_endpoint(websocket: WebSocket, room_id: str):
    await websocket.accept()

    # ── Assign slot ──────────────────────────────────────────────────────────
    if room_id not in rooms:
        rooms[room_id] = {"white": None, "black": None}

    room = rooms[room_id]

    if room["white"] is None:
        room["white"] = websocket
        my_color = "white"
    elif room["black"] is None:
        room["black"] = websocket
        my_color = "black"
    else:
        await safe_send(websocket, {"type": "error", "message": "Room is full"})
        await websocket.close()
        return

    log.info(f"Room {room_id}: {my_color} connected")

    # Tell this player their color
    await safe_send(websocket, {"type": "welcome", "color": my_color})

    # If both slots now filled → tell both to start
    if room["white"] and room["black"]:
        for ws in (room["white"], room["black"]):
            await safe_send(ws, {"type": "start"})
        log.info(f"Room {room_id}: game started")

    # ── Main receive loop ────────────────────────────────────────────────────
    try:
        while True:
            data = await websocket.receive_json()
            msg_type = data.get("type")
            opponent = room["black"] if my_color == "white" else room["white"]

            if msg_type in ("move", "reset"):
                if opponent:
                    await safe_send(opponent, data)
            elif msg_type == "ping":
                pass  # keep-alive, ignore

    except (WebSocketDisconnect, Exception) as e:
        log.info(f"Room {room_id}: {my_color} disconnected ({type(e).__name__})")

    finally:
        # Free slot
        room[my_color] = None

        # Notify opponent
        opponent = room["black"] if my_color == "white" else room["white"]
        if opponent:
            await safe_send(opponent, {"type": "opponent_left"})

        # Clean up empty room
        if room["white"] is None and room["black"] is None:
            rooms.pop(room_id, None)
            log.info(f"Room {room_id}: removed")