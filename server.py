import asyncio
import json
import random
import string
from typing import Dict, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response

app = FastAPI(title="MemClub Server")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

rooms: Dict[str, dict] = {}
room_tasks: Dict[str, asyncio.Task] = {}


def generate_room_code() -> str:
    while True:
        code = "".join(random.choices(string.digits, k=4))
        if code not in rooms:
            return code


class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[str, WebSocket] = {}

    async def connect(self, player_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[player_id] = websocket

    def disconnect(self, player_id: str):
        self.active_connections.pop(player_id, None)

    async def send_personal(self, player_id: str, message: dict):
        ws = self.active_connections.get(player_id)
        if ws:
            try:
                await ws.send_text(json.dumps(message, ensure_ascii=False))
            except Exception:
                self.disconnect(player_id)

    async def broadcast_room(self, room_code: str, message: dict):
        room = rooms.get(room_code)
        if not room:
            return
        for p in list(room["players"]):
            if not p["is_bot"]:
                await self.send_personal(p["id"], message)


manager = ConnectionManager()


async def broadcast_room_state(room_code: str):
    room = rooms.get(room_code)
    if not room:
        return

    public_players = [
        {
            "id": p["id"],
            "nick": p["nick"],
            "avatar": p["avatar"],
            "score": p["score"],
            "is_bot": p["is_bot"],
            "is_host": p["id"] == room["host_id"],
            "has_played": p["id"] in room["played_cards"],
            "has_voted": p["id"] in room["votes"],
        }
        for p in room["players"]
    ]

    revealed_cards = []
    if room["phase"] in ["voting", "round_result"]:
        for pid, card_id in room["played_cards"].items():
            player_obj = next((x for x in room["players"] if x["id"] == pid), None)
            revealed_cards.append(
                {
                    "player_id": pid,
                    "nick": player_obj["nick"] if player_obj else "Игрок",
                    "card": card_id,
                    "votes_count": list(room["votes"].values()).count(pid),
                }
            )

    for p in list(room["players"]):
        if p["is_bot"]:
            continue
        state = {
            "type": "room_state",
            "code": room_code,
            "host_id": room["host_id"],
            "settings": room["settings"],
            "phase": room["phase"],
            "current_round": room["current_round"],
            "current_situation": room["current_situation"],
            "first_player_id": room["first_player_id"],
            "timer": room["timer"],
            "players": public_players,
            "my_hand": p["hand"],
            "my_played_card": room["played_cards"].get(p["id"]),
            "my_vote": room["votes"].get(p["id"]),
            "revealed_cards": revealed_cards,
        }
        await manager.send_personal(p["id"], state)


def deal_cards_to_player(room: dict, player: dict):
    total_cards = max(1, int(room["settings"]["total_cards"]))
    used = set(room["used_cards"])
    available = [i for i in range(1, total_cards + 1) if i not in used]

    while len(player["hand"]) < 5:
        if not available:
            all_in_hands = set(c for pl in room["players"] for c in pl["hand"])
            available = [i for i in range(1, total_cards + 1) if i not in all_in_hands]
            room["used_cards"] = list(all_in_hands)
            if not available:
                available = list(range(1, total_cards + 1))
        card = random.choice(available)
        available.remove(card)
        room["used_cards"].append(card)
        player["hand"].append(card)


async def run_game_loop(room_code: str):
    room = rooms.get(room_code)
    if not room:
        return

    try:
        situations = list(room["situations_list"]) or ["Когда забыл выключить утюг"]
        random.shuffle(situations)
        sit_index = 0

        if not room["players"]:
            return
        first_player = random.choice(room["players"])
        room["first_player_id"] = first_player["id"]

        for r in range(1, room["settings"]["rounds"] + 1):
            if room_code not in rooms or not room["players"]:
                return
            room["current_round"] = r
            room["played_cards"] = {}
            room["votes"] = {}

            if sit_index >= len(situations):
                sit_index = 0
                random.shuffle(situations)
            room["current_situation"] = situations[sit_index]
            sit_index += 1

            for p in room["players"]:
                deal_cards_to_player(room, p)

            room["phase"] = "playing"
            room["timer"] = room["settings"]["turn_time"]
            await broadcast_room_state(room_code)

            for p in room["players"]:
                if p["is_bot"] and p["hand"]:
                    chosen = random.choice(p["hand"])
                    p["hand"].remove(chosen)
                    room["played_cards"][p["id"]] = chosen

            while room["timer"] > 0:
                if room_code not in rooms:
                    return
                if len(room["played_cards"]) >= len(room["players"]):
                    break
                await asyncio.sleep(1)
                room["timer"] -= 1
                await broadcast_room(room_code, {"type": "timer_tick", "timer": room["timer"]})

            for p in room["players"]:
                if p["id"] not in room["played_cards"] and p["hand"]:
                    chosen = random.choice(p["hand"])
                    p["hand"].remove(chosen)
                    room["played_cards"][p["id"]] = chosen

            room["phase"] = "voting"
            room["timer"] = room["settings"]["vote_time"]
            await broadcast_room_state(room_code)

            for p in room["players"]:
                if p["is_bot"]:
                    candidates = [pl["id"] for pl in room["players"] if pl["id"] != p["id"]]
                    if candidates:
                        room["votes"][p["id"]] = random.choice(candidates)

            while room["timer"] > 0:
                if room_code not in rooms:
                    return
                if len(room["votes"]) >= len(room["players"]):
                    break
                await asyncio.sleep(1)
                room["timer"] -= 1
                await broadcast_room(room_code, {"type": "timer_tick", "timer": room["timer"]})

            for _, target_id in room["votes"].items():
                if target_id != "skip":
                    target_player = next((pl for pl in room["players"] if pl["id"] == target_id), None)
                    if target_player:
                        target_player["score"] += 1

            room["phase"] = "round_result"
            room["timer"] = 5
            await broadcast_room_state(room_code)
            await asyncio.sleep(5)

        if room_code in rooms:
            room["phase"] = "game_over"
            await broadcast_room_state(room_code)
    except asyncio.CancelledError:
        pass


@app.get("/")
async def health_check():
    return JSONResponse({"status": "MemClub Server Running", "active_rooms": len(rooms)})


@app.get("/favicon.ico")
async def favicon():
    return Response(status_code=204)


async def handle_ws_session(websocket: WebSocket, player_id: str):
    await manager.connect(player_id, websocket)
    current_room: Optional[str] = None

    try:
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            action = data.get("action")

            if action == "ping":
                await manager.send_personal(player_id, {"type": "pong"})

            elif action == "create_room":
                code = generate_room_code()
                settings = data.get("settings", {})
                rounds = max(3, min(15, int(settings.get("rounds", 5))))
                turn_time = max(10, min(120, int(settings.get("turn_time", 30))))
                vote_time = max(10, min(120, int(settings.get("vote_time", 20))))
                total_cards = max(1, min(200, int(settings.get("total_cards", 20))))

                sits = data.get("situations") or ["Когда забыл выключить утюг"]
                rooms[code] = {
                    "host_id": player_id,
                    "settings": {
                        "rounds": rounds,
                        "turn_time": turn_time,
                        "vote_time": vote_time,
                        "total_cards": total_cards,
                    },
                    "players": [
                        {
                            "id": player_id,
                            "nick": str(data.get("nick", "Игрок"))[:18],
                            "avatar": data.get("avatar", ""),
                            "score": 0,
                            "is_bot": False,
                            "hand": [],
                        }
                    ],
                    "phase": "lobby",
                    "current_round": 0,
                    "current_situation": "",
                    "situations_list": sits,
                    "first_player_id": None,
                    "timer": 0,
                    "used_cards": [],
                    "played_cards": {},
                    "votes": {},
                }
                current_room = code
                await broadcast_room_state(code)

            elif action == "join_room":
                code = str(data.get("code", "")).strip()
                room = rooms.get(code)
                if not room:
                    await manager.send_personal(player_id, {"type": "error", "message": "Комната не найдена!"})
                    continue
                if room["phase"] != "lobby":
                    await manager.send_personal(player_id, {"type": "error", "message": "Игра уже началась!"})
                    continue
                if len(room["players"]) >= 10:
                    await manager.send_personal(player_id, {"type": "error", "message": "Комната переполнена!"})
                    continue

                if not any(p["id"] == player_id for p in room["players"]):
                    room["players"].append(
                        {
                            "id": player_id,
                            "nick": str(data.get("nick", "Игрок"))[:18],
                            "avatar": data.get("avatar", ""),
                            "score": 0,
                            "is_bot": False,
                            "hand": [],
                        }
                    )
                current_room = code
                await broadcast_room_state(code)

            elif action == "add_bot" and current_room in rooms:
                room = rooms[current_room]
                if room["host_id"] == player_id and room["phase"] == "lobby" and len(room["players"]) < 10:
                    bot_names = ["Мемолог", "Ботик", "Шутник", "КринжМастер", "Сигма", "Душнила", "Рофлер"]
                    used_nicks = {p["nick"] for p in room["players"]}
                    avail_names = [n for n in bot_names if f"🤖 {n}" not in used_nicks]
                    name = random.choice(avail_names) if avail_names else f"Бот {len(room['players'])}"
                    bot_id = f"bot_{random.randint(10000, 99999)}"
                    room["players"].append(
                        {
                            "id": bot_id,
                            "nick": f"🤖 {name}",
                            "avatar": "",
                            "score": 0,
                            "is_bot": True,
                            "hand": [],
                        }
                    )
                    await broadcast_room_state(current_room)

            elif action == "kick_player" and current_room in rooms:
                room = rooms[current_room]
                target_id = data.get("target_id")
                if room["host_id"] == player_id and target_id != player_id:
                    room["players"] = [p for p in room["players"] if p["id"] != target_id]
                    await manager.send_personal(target_id, {"type": "kicked"})
                    await broadcast_room_state(current_room)

            elif action == "start_game" and current_room in rooms:
                room = rooms[current_room]
                if room["host_id"] == player_id and len(room["players"]) >= 2:
                    existing_task = room_tasks.get(current_room)
                    if existing_task and not existing_task.done():
                        existing_task.cancel()
                    room_tasks[current_room] = asyncio.create_task(run_game_loop(current_room))
                else:
                    await manager.send_personal(player_id, {"type": "error", "message": "Нужно минимум 2 игрока!"})

            elif action == "play_card" and current_room in rooms:
                room = rooms[current_room]
                if room["phase"] == "playing" and player_id not in room["played_cards"]:
                    card_id = int(data.get("card"))
                    player_obj = next((p for p in room["players"] if p["id"] == player_id), None)
                    if player_obj and card_id in player_obj["hand"]:
                        player_obj["hand"].remove(card_id)
                        room["played_cards"][player_id] = card_id
                        await broadcast_room_state(current_room)

            elif action == "vote_card" and current_room in rooms:
                room = rooms[current_room]
                if room["phase"] == "voting" and player_id not in room["votes"]:
                    target_id = data.get("target_id")
                    if target_id != player_id:
                        room["votes"][player_id] = target_id
                        await broadcast_room_state(current_room)

            elif action == "restart_lobby" and current_room in rooms:
                room = rooms[current_room]
                if room["host_id"] == player_id:
                    t = room_tasks.get(current_room)
                    if t and not t.done():
                        t.cancel()
                    room["phase"] = "lobby"
                    room["current_round"] = 0
                    room["played_cards"] = {}
                    room["votes"] = {}
                    room["used_cards"] = []
                    for p in room["players"]:
                        p["score"] = 0
                        p["hand"] = []
                    await broadcast_room_state(current_room)

            elif action == "leave_room" and current_room in rooms:
                room = rooms[current_room]
                room["players"] = [p for p in room["players"] if p["id"] != player_id]
                human_players = [p for p in room["players"] if not p["is_bot"]]
                if not human_players:
                    t = room_tasks.pop(current_room, None)
                    if t and not t.done():
                        t.cancel()
                    rooms.pop(current_room, None)
                else:
                    if room["host_id"] == player_id:
                        room["host_id"] = human_players[0]["id"]
                    await broadcast_room_state(current_room)
                current_room = None

    except WebSocketDisconnect:
        manager.disconnect(player_id)
        if current_room and current_room in rooms:
            room = rooms[current_room]
            room["players"] = [p for p in room["players"] if p["id"] != player_id]
            human_players = [p for p in room["players"] if not p["is_bot"]]
            if not human_players:
                t = room_tasks.pop(current_room, None)
                if t and not t.done():
                    t.cancel()
                rooms.pop(current_room, None)
            else:
                if room["host_id"] == player_id:
                    room["host_id"] = human_players[0]["id"]
                await broadcast_room_state(current_room)


@app.websocket("/ws/{player_id}")
async def websocket_endpoint_with_id(websocket: WebSocket, player_id: str):
    await handle_ws_session(websocket, player_id)


@app.websocket("/ws")
async def websocket_endpoint_default(websocket: WebSocket):
    await handle_ws_session(websocket, "guest_" + "".join(random.choices(string.digits, k=6)))
