"""Dog Island room directory and area-aware relay. No game assets on server."""
import asyncio
import hashlib
import re
import base64
import binascii
from collections import deque
from contextlib import suppress
from dataclasses import dataclass, field
import json
import math
import os
import secrets
import time
import zlib

from aiohttp import web, WSMsgType

PROTOCOL = 1
GAME = "dog-island-slus21551-v1"
START_AREA = 4100
MAX_PLAYERS = 40
MAX_ROOMS = 256
TICKET_SECONDS = 120
RECONNECT_SECONDS = 30


def clean_text(value, maximum):
    if not isinstance(value, str):
        raise ValueError("Text required")
    value = " ".join(value.split())
    # The extracted Latin game font supports these characters. Unsupported
    # characters are rejected, not replaced with misleading blank glyphs.
    if not 1 <= len(value) <= maximum or any(not 32 <= ord(c) <= 255 for c in value):
        raise ValueError(f"Use 1â€“{maximum} supported letters, numbers or punctuation")
    return value


COSMETIC_IDS = frozenset([-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 113, 114, 115, 116, 200, 201, 202, 203, 204, 205, 206, 207, 208, 209, 210, 211, 212, 213, 214, 215, 216, 217, 218, 219, 220, 221, 222, 223, 224, 225, 226, 227, 228, 229, 230, 231, 232, 233, 234, 235, 236, 237, 238, 239, 1000, 1001, 1002, 1003, 1004, 1005, 1100, 1101, 1102, 1103, 1104, 1105, 1106, 1107, 1108, 1200, 1201, 1202, 1203, 1204, 1205, 1206, 1207, 2000, 2001, 2002, 2003, 2004, 2005, 2006, 2007, 2008, 2009, 2010, 2011, 2012, 2013, 2014, 2015, 2016, 2017, 2018, 2019, 2020, 2021, 2022, 2023, 2024, 2025, 2026, 2027, 2028, 2029, 2030, 2031, 2032, 2033, 2034, 2035, 2036, 2037, 2038, 2100, 2101, 2102, 2103, 2104, 2105, 2106, 2107, 2108, 2109, 2110, 2111, 2112, 2113, 2114, 2115, 2116, 2117, 2118, 2119, 2120, 2121, 2122, 2123, 2200, 2201, 2202, 2204, 2205, 2206, 2207, 2208, 2209, 2210, 2211, 2212, 2213])


class Bucket:
    def __init__(self, rate, burst):
        self.rate, self.burst, self.tokens, self.at = rate, burst, burst, time.monotonic()

    def take(self):
        now = time.monotonic()
        self.tokens = min(self.burst, self.tokens + (now - self.at) * self.rate)
        self.at = now
        if self.tokens < 1:
            return False
        self.tokens -= 1
        return True


@dataclass
class Player:
    id: str
    token: str
    nickname: str
    expires: float
    profile: str = ""
    friends: tuple = ()
    fishing_at: float = 0.
    wire2: bool = False
    listening: bool = False
    stream: bool = False
    pending: dict = field(default_factory=dict)
    audio: list = field(default_factory=list)
    heard: dict = field(default_factory=dict)
    ack_tick: int = 0
    sent_tick: int = 0
    sent_at: float = 0.
    ping_ms: int = -1
    roster_at: float = 0.
    wants_roster: bool = False
    moved_at: float = 0.
    ws: object = None
    out: object = field(default_factory=lambda: asyncio.Queue(maxsize=64))
    state: dict = field(default_factory=lambda: dict(area=START_AREA, epoch=0, seq=-1,
        x=0., y=0., z=0., yaw=0., animation=0, phase=0., visible=False))
    move_limit: object = field(default_factory=lambda: Bucket(30, 60))
    chat_limit: object = field(default_factory=lambda: Bucket(1, 4))

    def public(self):
        state = dict(self.state)
        state["visible"] = state["visible"] and time.monotonic() - self.moved_at < 3
        return dict(id=self.id, nickname=self.nickname, **state)


@dataclass
class Room:
    id: str
    code: str
    name: str
    public: bool
    maximum: int
    host: str = ""
    players: dict = field(default_factory=dict)
    history: object = field(default_factory=lambda: deque(maxlen=200))
    chat_seq: int = 0
    bans: set = field(default_factory=set)

    def listing(self):
        return dict(id=self.id, name=self.name, players=len(self.players), maximum=self.maximum)


class Service:
    def __init__(self):
        self.rooms, self.codes, self.tokens, self.requests = {}, {}, {}, {}

    def enqueue(self, player, message):
        if player.ws is None:
            return
        try:
            player.out.put_nowait(message)
        except asyncio.QueueFull:
            # Slow clients cannot build an unbounded queue or stall their room.
            if not player.ws.closed:
                asyncio.create_task(player.ws.close(code=1013, message=b"Connection too slow"))

    def broadcast(self, room, message):
        for p in room.players.values():
            self.enqueue(p, message)

    @staticmethod
    def identity(data):
        key = data.get("profile", "")
        friends = data.get("friends", [])
        if not isinstance(key, str) or (key and not re.fullmatch("[0-9a-f]{64}", key)):
            raise ValueError("Invalid profile")
        if not isinstance(friends, list) or len(friends)>100 or not all(
                isinstance(f,str) and re.fullmatch("[A-F0-9]{16}",f) for f in friends):
            raise ValueError("Invalid friend list")
        code = hashlib.sha256(key.encode()).hexdigest()[:16].upper() if key else ""
        return code, tuple(friends) if key else ()

    def find_friends(self, profile, friends):
        if not profile:
            return
        for room in self.rooms.values():
            if not room.public or profile in room.bans:
                continue
            for peer in room.players.values():
                if peer.ws is not None and profile in peer.friends and peer.profile in friends:
                    yield room, peer

    async def friends_online(self, request):
        identity = self.identity(await self.body(request))
        return web.json_response(dict(online=[dict(code=p.profile,nickname=p.nickname,room=r.listing())
            for r,p in self.find_friends(*identity)]))

    def reserve(self, room, nickname, identity=("",())):
        profile, friends = identity
        if (profile or "guest:"+nickname.casefold()) in room.bans:
            raise web.HTTPForbidden(text="Banned from this room")
        if len(room.players) >= room.maximum:
            raise web.HTTPConflict(text="Room is full")
        p = Player(secrets.token_hex(8), secrets.token_urlsafe(32), nickname,
                   time.monotonic() + TICKET_SECONDS)
        p.profile, p.friends = profile, friends
        room.players[p.id] = p
        self.tokens[p.token] = (room, p)
        if not room.host:
            room.host = p.id
        return dict(protocol=PROTOCOL, room=room.listing(), code=room.code,
                    player=p.id, token=p.token, start_area=START_AREA, expires_in=TICKET_SECONDS)

    def remove(self, room, p):
        room.players.pop(p.id, None)
        self.tokens.pop(p.token, None)
        if not room.players:
            self.rooms.pop(room.id, None)
            self.codes.pop(room.code, None)
            return
        if room.host == p.id:
            room.host = next(iter(room.players))
        for peer in room.players.values():peer.heard.pop(p.id,None)
        self.broadcast(room, dict(type="left", player=p.id, host=room.host))

    def reap(self):
        now = time.monotonic()
        for room in list(self.rooms.values()):
            for p in list(room.players.values()):
                if p.ws is None and p.expires < now:
                    self.remove(room, p)
        self.requests = {k: v for k, v in self.requests.items() if now - v.at < 120}

    async def body(self, request):
        data = await request.json()
        if not isinstance(data, dict) or data.get("protocol") != PROTOCOL or data.get("game") != GAME:
            raise web.HTTPConflict(text="Incompatible game or multiplayer version")
        return data

    async def list_rooms(self, request):
        self.reap()
        return web.json_response(dict(protocol=PROTOCOL, rooms=[r.listing()
            for r in self.rooms.values() if r.public]))

    async def create(self, request):
        data = await self.body(request)
        nickname = clean_text(data.get("nickname"), 24)
        identity = self.identity(data)
        name = clean_text(data.get("name", nickname + "'s room"), 40)
        maximum = data.get("maximum", 8)
        public = data.get("public", True)
        if type(maximum) is not int or not 2 <= maximum <= MAX_PLAYERS or type(public) is not bool:
            raise ValueError("Room size must be 2â€“40 and visibility must be public or private")
        self.reap()
        if len(self.rooms) >= MAX_ROOMS:
            raise web.HTTPServiceUnavailable(text="Room service is full")
        while True:
            code = f"{secrets.randbelow(1000000):06d}"
            if code not in self.codes:
                break
        room = Room(secrets.token_hex(12), code, name, public, maximum)
        self.rooms[room.id] = room
        self.codes[code] = room
        return web.json_response(self.reserve(room, nickname, identity), status=201)

    async def join(self, request):
        data = await self.body(request)
        nickname = clean_text(data.get("nickname"), 24)
        identity = self.identity(data)
        self.reap()
        if "friend" in data:
            room = next((r for r,p in self.find_friends(*identity)
                         if p.profile==data["friend"] and r.id==data.get("room")),None)
        elif data.get("quick") is True:
            room = next((r for r in self.rooms.values() if r.public and len(r.players) < r.maximum and (identity[0] or "guest:"+nickname.casefold()) not in r.bans), None)
        elif "code" in data:
            code = data["code"]
            if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit():
                raise ValueError("Enter a six-digit room code")
            room = self.codes.get(code)
        else:
            room = self.rooms.get(data.get("room", ""))
            if room and not room.public:
                room = None
        if room is None:
            raise web.HTTPNotFound(text="No matching room is available")
        return web.json_response(self.reserve(room, nickname, identity))

    def session(self, request):
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer ") or auth[7:] not in self.tokens:
            raise web.HTTPUnauthorized(text="Room session expired")
        room, p = self.tokens[auth[7:]]
        if p.ws is None and p.expires < time.monotonic():
            self.remove(room, p)
            raise web.HTTPUnauthorized(text="Room session expired")
        return room, p

    async def leave(self, request):
        room, p = self.session(request)
        if p.ws is not None:
            await p.ws.close(code=1000, message=b"Left room")
        self.remove(room, p)
        return web.json_response(dict(ok=True))

    def move(self, p, data):
        if not p.move_limit.take():
            return
        ack = data.get("state_ack", 0)
        if type(ack) is int and 0 <= ack <= p.sent_tick:
            if ack in p.pending and ack > p.ack_tick:
                sample = max(1, round((time.monotonic() - p.pending[ack]) * 1000))
                p.ping_ms = sample if p.ping_ms < 0 else round((3*p.ping_ms + sample)/4)
            p.ack_tick = max(p.ack_tick, ack)
            while p.pending and next(iter(p.pending)) <= ack:
                del p.pending[next(iter(p.pending))]
        p.stream = p.wire2 and data.get("stream") == 1
        p.wants_roster = data.get("roster") is True
        area, epoch, seq = data.get("area"), data.get("epoch"), data.get("seq")
        if type(area) is not int or not 1000 <= area <= 5400:
            raise ValueError("Invalid area")
        if type(epoch) is not int or not 0 <= epoch <= 0x7fffffff:
            raise ValueError("Invalid area revision")
        if type(seq) is not int or not 0 <= seq <= 0x7fffffff:
            raise ValueError("Invalid movement sequence")
        # Stage revision prevents delayed packets from putting a dog back into
        # its previous area. IDs and nicknames always come from the session.
        if epoch < p.state["epoch"] or seq <= p.state["seq"]:
            return
        if area != p.state["area"] and epoch <= p.state["epoch"]:
            return
        values = {}
        for key, limit in (("x", 1e6), ("y", 1e6), ("z", 1e6), ("yaw", 100), ("phase", 1e6)):
            value = data.get(key)
            if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > limit:
                raise ValueError("Invalid movement value")
            values[key] = float(value)
        for key, default in (("head_x", 0.), ("head_y", -55.), ("head_z", 0.)):
            value = data.get(key, default)
            if type(value) not in (int, float) or not math.isfinite(value) or abs(value) > 500:
                raise ValueError("Invalid head anchor")
            values[key] = float(value)
        animation, visible = data.get("animation"), data.get("visible", True)
        if type(animation) is not int or not 0 <= animation <= 65535 or type(visible) is not bool:
            raise ValueError("Invalid animation or visibility")
        pose = data.get("pose", p.state.get("pose", ""))
        if not isinstance(pose, str) or len(pose) > 4096:
            raise ValueError("Invalid pose")
        try:
            decoded = base64.b64decode(pose, validate=True)
        except (ValueError, binascii.Error):
            raise ValueError("Invalid pose")
        if len(decoded) % 24 or len(decoded) > 128 * 24:
            raise ValueError("Invalid pose size")
        # Optional appearance extension: old clients remain supported. Never retain
        # matrices from a different model when only an identity update arrives.
        appearance = data.get("appearance", p.state.get("appearance"))
        extra = {}
        if appearance is not None:
            if not isinstance(appearance, dict):
                raise ValueError("Invalid appearance")
            model, coat, items = appearance.get("model"), appearance.get("coat"), appearance.get("items")
            if type(model) is not int or not 1 <= model <= 48 or type(coat) is not int or not 0 <= coat <= 3:
                raise ValueError("Invalid breed or coat")
            if not isinstance(items, list) or len(items) != 3 or any(type(x) is not int or x not in COSMETIC_IDS for x in items):
                raise ValueError("Invalid cosmetics")
            appearance = dict(model=model, coat=coat, items=list(items))
            same = appearance == p.state.get("appearance")
            def matrix_field(key, maximum):
                value = data.get(key, p.state.get(key, "") if same else "")
                if not isinstance(value, str) or len(value) > maximum * 32:
                    raise ValueError("Invalid appearance matrices")
                try:
                    raw = base64.b64decode(value, validate=True)
                except (ValueError, binascii.Error):
                    raise ValueError("Invalid appearance matrices")
                if len(raw) % 24 or len(raw) > maximum * 24:
                    raise ValueError("Invalid appearance matrix size")
                return value, len(raw)
            world, world_size = matrix_field("world_pose", 128)
            if world_size and world_size != len(decoded):
                raise ValueError("Mismatched body matrices")
            item_poses = data.get("item_poses", p.state.get("item_poses", ["", "", ""]) if same else ["", "", ""])
            if not isinstance(item_poses, list) or len(item_poses) != 3:
                raise ValueError("Invalid accessory poses")
            checked = []
            for item, value in zip(items, item_poses):
                if not isinstance(value, str) or len(value) > 4096:
                    raise ValueError("Invalid accessory pose")
                try:
                    raw = base64.b64decode(value, validate=True)
                except (ValueError, binascii.Error):
                    raise ValueError("Invalid accessory pose")
                if len(raw) % 48 or len(raw) > 128 * 24 or (item == -1 and raw):
                    raise ValueError("Invalid accessory matrix size")
                checked.append(value)
            extra = dict(appearance=appearance, world_pose=world, item_poses=checked)
        # One ephemeral 100ms mono packet per movement. Never put audio into public state or history.
        p.listening = data.get("listen") is True
        audio = data.get("speech", "")
        if not visible or not p.listening or area != p.state["area"]:
            p.audio.clear()
        if visible and p.listening and isinstance(audio, str) and len(audio)==2136:
            try:
                if len(base64.b64decode(audio, validate=True))==1600:
                    p.audio.append((seq,time.monotonic(),audio))
                    del p.audio[:-3]
            except ValueError:
                pass
        p.state = dict(area=area, epoch=epoch, seq=seq, animation=animation, visible=visible, pose=pose, **values, **extra)
        p.moved_at = time.monotonic()
        if visible and 100 <= animation <= 116:
            p.fishing_at = p.moved_at

    def nearby(self,room,p):
        now=time.monotonic()
        if not p.listening or not p.state["visible"] or now-p.moved_at>.5:
            return []
        peers=[]
        for x in room.players.values():
            if x is p or x.ws is None or not x.audio or not x.state["visible"] or now-x.moved_at>.25:
                continue
            if x.state["area"]!=p.state["area"]:
                continue
            distance=math.sqrt(sum((x.state[k]-p.state[k])**2 for k in ("x","y","z")))
            if distance<1000:
                for seq,at,audio in x.audio:
                    if now-at<.25 and seq>p.heard.get(x.id,-1):
                        peers.append((distance,x,seq,audio))
                        break
        result=[]
        for distance,x,seq,audio in sorted(peers,key=lambda pair:pair[0])[:6]:
            p.heard[x.id]=seq
            result.append(dict(player=x.id,audio=audio,gain=min(1.,(1000-distance)/800)))
        return result

    def chat(self, room, p, data):
        if not p.chat_limit.take():
            self.enqueue(p, dict(type="error", message="Please wait before sending another message"))
            return
        text = clean_text(data.get("text"), 240)
        room.chat_seq += 1
        message = dict(type="chat", id=room.chat_seq, player=p.id, nickname=p.nickname,
                       text=text, area=p.state["area"], time=int(time.time() * 1000))
        room.history.append(message)
        self.broadcast(room, message)

    async def moderate(self, room, sender, data):
        target_id = data.get("target")
        target = room.players.get(target_id) if isinstance(target_id,str) else None
        if sender.id!=room.host or not target or target is sender:
            self.enqueue(sender,dict(type="error",message="Only the room host can remove another player."))
            return
        ban = data["type"]=="ban"
        if ban:
            room.bans.add(target.profile or "guest:"+target.nickname.casefold())
        self.remove(room,target)
        if target.ws is not None:
            # Let the socket's own writer finish queued messages and close cleanly.
            self.enqueue(target,dict(type="removed",reason="Banned" if ban else "Kicked"))


    def caught(self,room,p,data):
        fish=data.get("fish")
        if type(fish)!=int or not 5001<=fish<=5050 or not p.fishing_at or time.monotonic()-p.fishing_at>5:
            return
        p.fishing_at=0.
        if not p.chat_limit.take():
            return
        room.chat_seq+=1
        msg=dict(type="chat",id=room.chat_seq,player=p.id,nickname=p.nickname,
                 text="Caught a fish!",fish=fish,area=p.state["area"],time=int(time.time()*1000))
        room.history.append(msg)
        self.broadcast(room,msg)

    async def socket(self, request):
        room, p = self.session(request)
        if p.ws is not None:
            raise web.HTTPConflict(text="Session already connected")
        ws = web.WebSocketResponse(heartbeat=15, max_msg_size=32768, compress=False)
        await ws.prepare(request)
        if self.tokens.get(p.token) is None or p.ws is not None:
            await ws.close(code=4002,message=b"Session no longer available")
            return ws
        p.ws = ws
        p.wire2 = request.query.get("wire") == "2"
        p.ack_tick = p.sent_tick = 0
        p.pending.clear()
        p.stream = False
        p.roster_at = p.sent_at = 0.
        p.ping_ms = -1
        p.out = asyncio.Queue(maxsize=64)
        p.expires = float("inf")
        self.enqueue(p, dict(type="welcome", proximity=1, protocol=PROTOCOL, player=p.id,
            code=room.code, room=room.listing(), host=room.host,
            members=[dict(id=x.id, nickname=x.nickname) for x in room.players.values()],
            history=list(room.history)))
        self.broadcast(room, dict(type="joined", player=p.id, nickname=p.nickname))

        async def send():
            while True:
                message = await p.out.get()
                try:
                    if p.wire2:
                        raw = json.dumps(message, separators=(',', ':')).encode('utf-8')
                        packed = zlib.compressobj(level=3, wbits=-15)
                        await asyncio.wait_for(ws.send_bytes(b'DI02' + packed.compress(raw) + packed.flush()), timeout=3)
                    else:
                        await asyncio.wait_for(ws.send_json(message), timeout=3)
                    if message["type"]=="removed":
                        await ws.close(code=4003 if message["reason"]=="Banned" else 4002)
                        return
                except (ConnectionError, asyncio.TimeoutError):
                    await ws.close(code=1013, message=b'Connection too slow')
                    return

        writer = asyncio.create_task(send())
        try:
            async for msg in ws:
                if msg.type != WSMsgType.TEXT:
                    if msg.type in (WSMsgType.ERROR, WSMsgType.CLOSE):
                        break
                    await ws.close(code=1003, message=b"Text protocol required")
                    break
                try:
                    data = json.loads(msg.data)
                    if not isinstance(data, dict):
                        raise ValueError("Object required")
                    if p.id not in room.players:
                        continue
                    if data.get("type") in ("kick","ban"):
                        await self.moderate(room,p,data)
                    elif data.get("type")=="caught":
                        self.caught(room,p,data)
                    elif data.get("type") == "move":
                        self.move(p, data)
                    elif data.get("type") == "chat":
                        self.chat(room, p, data)
                    elif data.get("type") == "ping":
                        self.enqueue(p, dict(type="pong", time=int(time.time() * 1000)))
                    else:
                        raise ValueError("Unknown message")
                except (ValueError, TypeError):
                    await ws.close(code=1008, message=b"Invalid message")
                    break
        finally:
            writer.cancel()
            with suppress(asyncio.CancelledError, ConnectionError, asyncio.TimeoutError):
                await writer
            p.ws = None
            p.audio.clear()
            p.listening = False
            p.state["visible"] = False
            p.expires = time.monotonic() + RECONNECT_SECONDS
            self.broadcast(room, dict(type="disconnected", player=p.id))
        return ws

    async def ticks(self):
        tick = 0
        deadline = time.monotonic()
        while True:
            tick += 1
            for room in list(self.rooms.values()):
                for p in room.players.values():
                    # Legacy clients use stop-and-wait. Updated clients pipeline
                    # bounded snapshots to keep latency out of the tick rate.
                    if not p.stream and tick % 2:
                        continue
                    if p.ws is None or p.out.qsize() or (p.wire2 and len(p.pending)>=(16 if p.stream else 1)):
                        continue
                    # A full area snapshot makes departures and teleports
                    # unambiguous. Remote dogs never cross room boundaries.
                    p.sent_tick = tick
                    p.sent_at = time.monotonic()
                    if len(p.pending)>=16:
                        del p.pending[next(iter(p.pending))]
                    p.pending[tick] = p.sent_at
                    if p.wants_roster and p.sent_at >= p.roster_at:
                        p.roster_at = p.sent_at + 1
                        self.enqueue(p, dict(type="roster", host=room.host, clock=int(time.time())%86400, members=[
                            dict(id=x.id, nickname=x.nickname, ping=x.ping_ms)
                            for x in room.players.values() if x.ws is not None]))
                    self.enqueue(p, dict(type="state", voices=self.nearby(room,p) if not tick%2 else [], tick=tick, ack=p.state["seq"], area=p.state["area"],
                        players=[x.public() for x in room.players.values()
                                 if x.id != p.id and x.ws is not None and x.state["visible"]
                                 and x.state["area"] == p.state["area"]]))
            if tick % 40 == 0:
                self.reap()
            deadline = max(deadline+.05,time.monotonic())
            await asyncio.sleep(max(0,deadline-time.monotonic()))


SERVICE = web.AppKey("service", Service)


def make_app():
    service = Service()

    @web.middleware
    async def limits(request, handler):
        key = request.remote or "unknown"
        if key not in service.requests and len(service.requests) >= 10000:
            raise web.HTTPServiceUnavailable(text="Please try again later")
        bucket = service.requests.setdefault(key, Bucket(2, 120))
        if not bucket.take():
            raise web.HTTPTooManyRequests(text="Too many requests")
        try:
            response = await handler(request)
        except (ValueError, TypeError, json.JSONDecodeError):
            raise web.HTTPBadRequest(text="Invalid request")
        response.headers["Cache-Control"] = "no-store"
        return response

    app = web.Application(client_max_size=4096, middlewares=[limits])
    app[SERVICE] = service
    async def health(request):
        return web.json_response(dict(ok=True, protocol=PROTOCOL))
    app.router.add_get("/health", health)
    app.router.add_get("/v1/rooms", service.list_rooms)
    app.router.add_post("/v1/rooms", service.create)
    app.router.add_post("/v1/join", service.join)
    app.router.add_post("/v1/friends", service.friends_online)
    app.router.add_post("/v1/leave", service.leave)
    app.router.add_get("/v1/connect", service.socket)

    async def lifecycle(app):
        task = asyncio.create_task(service.ticks())
        yield
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        for room in list(service.rooms.values()):
            for p in list(room.players.values()):
                if p.ws is not None:
                    await p.ws.close(code=1001, message=b"Server shutting down")

    app.cleanup_ctx.append(lifecycle)
    return app


if __name__ == "__main__":
    web.run_app(make_app(), host=os.environ.get("DOG_BIND", "127.0.0.1"),
                port=int(os.environ.get("PORT", "8765")), access_log=None)
