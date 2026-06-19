from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import List, Dict
import random

app = FastAPI()

class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, List[WebSocket]] = {}
        # Lưu trữ trạng thái sẵn sàng của các phòng
        self.room_states: Dict[str, Dict] = {}

    async def connect(self, websocket: WebSocket, room_id: str):
        await websocket.accept()
        if room_id not in self.active_connections:
            self.active_connections[room_id] = []
            self.room_states[room_id] = {"ready_players": []}
            
        if len(self.active_connections[room_id]) >= 2:
            await websocket.send_json({"type": "error", "message": "Phòng đã đầy!"})
            await websocket.close()
            return False
            
        self.active_connections[room_id].append(websocket)
        return True

    def disconnect(self, websocket: WebSocket, room_id: str):
        if room_id in self.active_connections:
            self.active_connections[room_id].remove(websocket)
            if len(self.active_connections[room_id]) == 0:
                del self.active_connections[room_id]
                del self.room_states[room_id]

    async def broadcast_to_room(self, message: dict, room_id: str):
        if room_id in self.active_connections:
            for connection in self.active_connections[room_id]:
                await connection.send_json(message)

manager = ConnectionManager()

@app.websocket("/ws/{room_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str):
    is_connected = await manager.connect(websocket, room_id)
    if not is_connected: return

    players_count = len(manager.active_connections[room_id])
    await manager.broadcast_to_room({
        "type": "system",
        "message": f"Người chơi đã kết nối! Tổng số: {players_count}/2"
    }, room_id)

    try:
        while True:
            data = await websocket.receive_json()
            
            # Xử lý logic Sẵn sàng & Tung đồng xu
            if data.get("type") == "ready":
                ready_list = manager.room_states[room_id]["ready_players"]
                sender_id = data.get("sender")
                
                if sender_id not in ready_list:
                    ready_list.append(sender_id)
                
                # Khi đủ 2 người sẵn sàng -> Tung đồng xu
                if len(ready_list) == 2:
                    first_player = random.choice(ready_list)
                    await manager.broadcast_to_room({
                        "type": "start_game",
                        "first_player": first_player
                    }, room_id)
                    # Reset danh sách sẵn sàng cho ván sau (nếu có)
                    manager.room_states[room_id]["ready_players"] = []
            else:
                # Các tin nhắn bắn tàu thì chuyển tiếp bình thường
                await manager.broadcast_to_room(data, room_id)
            
    except WebSocketDisconnect:
        manager.disconnect(websocket, room_id)
        await manager.broadcast_to_room({
            "type": "system",
            "message": "Đối thủ đã ngắt kết nối."
        }, room_id)