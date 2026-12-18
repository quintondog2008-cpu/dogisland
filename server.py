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

HUNT_WAIT,HUNT_TIME=30,300
BUG_AREAS={1000,1100,1200,1300,1400,1500,2400,4200}
FISH_AREAS={200,300,1000,1100,1200,1300,1400,1800,1900,2200,2400,2601,3100}
FISH_POINTS=tuple(1<<tier for tier in (0,0,2,3,3,1,0,0,0,1,2,1,3,2,1,0,0,2,0,0,2,1,1,1,0,0,2,0,2,1,2,1,0,0,0,1,0,1,2,1,1,1,0,1,2,1,3,1,0,1))
SITE_HASH={1000: '8e6b799c8450b2c0bf55b417',
    1100: 'f3605740e8cfd2f6f5b2dc8f',
    1200: 'a24c7d61a74427a1876f330f',
    1300: 'af6cd0e662e8a095154e473c',
    1400: '9e6e55e5f4ee82eb92c66f1d',
    1500: '24efd017e0bde1ee8bbf4a9e',
    1501: 'ad1235be5f39d3da4f22f9b4',
    1502: '2dd22ad31010e02fe8642ba0',
    1600: '07a9bf796c41cdd62e19ae33',
    1700: 'c8278c4b140f38ff1a473493',
    1800: '924de7db3f0e2ab26956fabc',
    1900: 'f07b564085b896243e3c0662',
    2000: '3985ab00f31ed4c9cab9ba41',
    2100: '48bfd76a59711596787de01f',
    2200: 'a0a053703e258001a1990f24',
    2301: 'b1ad35ad67aadeda85821cad',
    2302: '8c769de58f39e157d08d49c2',
    2400: '8f41fe04953c0eedca415157',
    2500: '80ee0d63d16cfcf20392dd9c',
    2600: '87baa41caee86b16b67ab117',
    2601: 'da8de47dc9aed6b0848a8ba9',
    2800: '55c8319f1fb7c86b934514e0'}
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
    hunt_limit: object = field(default_factory=lambda: Bucket(3, 6))
    start_limit: object = field(default_factory=lambda: Bucket(1/60, 2))
    bark_limit: object = field(default_factory=lambda: Bucket(2, 2))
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
    bombs: dict = field(default_factory=dict)
    derbies: dict = field(default_factory=dict)
    hunts: dict = field(default_factory=dict)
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

    def hunt(self,room,p,data):
        now=time.monotonic()
        self.update_hunts(room,now)
        area=p.state["area"]
        h=room.hunts.get(area)
        def notice(text):
            self.enqueue(p,dict(type="hunt",event="notice",text=text))
        if not p.hunt_limit.take():
            return
        cmd=data.get("cmd")
        if cmd=="leave":
            for other in room.hunts.values():
                other["players"].discard(p.id)
            self.enqueue(p,dict(type="hunt",event="end",text="You left the hunt."))
            return
        if not p.public()["visible"] or data.get("area")!=area:
            return notice("Return to the field to play.")
        if cmd=="start":
            if h or area in room.derbies or area in room.bombs:return notice("A minigame is already underway here.")
            sites=data.get("sites")
            if area not in SITE_HASH or not isinstance(sites,list) or len(sites)>40:return notice("No treasure here.")
            if any(type(r)!=list or len(r)!=4 or any(type(n)!=int for n in r) for r in sites):return
            if hashlib.sha256(json.dumps(sites,separators=(',',':')).encode()).hexdigest()[:24]!=SITE_HASH[area]:
                return notice("Update your game to use this treasure map.")
            spots=data.get("spots",list(range(len(sites))))
            if not isinstance(spots,list) or not spots or len(spots)>len(sites) or any(type(i)!=int or not 0<=i<len(sites) for i in spots) or len(set(spots))!=len(spots):
                return notice("No reachable treasure on this trail.")
            if not p.start_limit.take():return notice("Wait a minute before starting another hunt.")
            h=room.hunts[area]=dict(players={p.id},sites=sites,spots=spots,found=set(),deadline=now+HUNT_WAIT,
                name=p.nickname,seen=set(),rank=0,round=secrets.randbelow(2000000000)+1)
            self.invite(room,area,h,now)
            return
        if not h or data.get("round")!=h["round"]:return notice("This invitation has expired.")
        if cmd=="join":
            if "goal" in h:return notice("The hunt has already started.")
            if data.get("sites")!=h["sites"]:
                return notice("Update your game to join this treasure map.")
            if data.get("spots",h["spots"])!=h["spots"]:
                return notice("Walk to the host's part of this area before joining.")
            h["players"].add(p.id)
            self.enqueue(p,dict(type="hunt",event="joined",area=area,round=h["round"],
                wait=math.ceil(h["deadline"]-now),text="You joined the Treasure Hunt!"))
        if cmd!="dig" or "goal" not in h or p.id not in h["players"]:return
        idx=data.get("site")
        if type(idx)!=int or not 0<=idx<len(h["sites"]):return
        item,x,y,z=h["sites"][idx]
        if idx not in h["spots"] or (p.id,idx) in h["found"] or sum((p.state[k]-v)**2 for k,v in zip("xyz",(x,y,z)))>125**2:return
        h["found"].add((p.id,idx))
        if item!=h["goal"]:
            for q in room.players.values():
                if q.id!=p.id and q.state["area"]==area:
                    self.enqueue(q,dict(type="hunt",event="find",name=p.nickname,area=area,site=idx,round=h["round"]))
            return
        h["players"].remove(p.id)
        h["rank"]+=1
        rank=h["rank"]
        suffix="th" if 11<=rank<=13 else {1:"st",2:"nd",3:"rd"}.get(rank%10,"th")
        result=f"{p.nickname} got {rank}{suffix} place!"
        prize=(25,15,10)[rank-1] if rank<=3 else 5
        h["deadline"]=min(h["deadline"],now+30)
        self.enqueue(p,dict(type="hunt",event="win",round=h["round"],reward=prize,
            text=f"{result} You earned {prize} Woofs."))
        for q in room.players.values():
            if q.state["area"]==area and q!=p:
                self.enqueue(q,dict(type="hunt",event="rank",round=h["round"],wait=math.ceil(h["deadline"]-now),
                    text=result))

    def invite(self,room,area,h,now):
        for q in room.players.values():
            if q.ws and q.public()["visible"] and q.state["area"]==area and q.id not in h["seen"]:
                h["seen"].add(q.id)
                self.enqueue(q,dict(type="hunt",event="joined" if q.id in h["players"] else "invite",
                    area=area,round=h["round"],wait=math.ceil(h["deadline"]-now),name=h["name"]))

    def update_hunts(self,room,now):
        for area,h in list(room.hunts.items()):
            h["seen"]={pid for pid in h["seen"] if pid in room.players and room.players[pid].state["area"]==area}
            for pid in list(h["players"]):
                q=room.players.get(pid)
                if not q or not q.ws or q.state["area"]!=area or (now>=h["deadline"] and not q.public()["visible"]):
                    h["players"].discard(pid)
                    if q:self.enqueue(q,dict(type="hunt",event="end",text="You left the hunt."))
            if not h["players"] or (now>=h["deadline"] and "goal" in h):
                del room.hunts[area]
                for pid in h["seen"]:
                    if pid in room.players:self.enqueue(room.players[pid],dict(type="hunt",event="expired",round=h["round"]))
                continue
            if "goal" in h:continue
            if now<h["deadline"]:
                self.invite(room,area,h,now)
                continue
            sites=h["sites"]
            goal=h["goal"]=secrets.choice(sorted(set(sites[i][0] for i in h["spots"])))
            # Everyone gets the same single winning spot. The client hides
            # other copies of this item using its existing active-site mask.
            winner=secrets.choice([i for i in h["spots"] if sites[i][0]==goal])
            h["spots"]=[i for i in h["spots"] if sites[i][0]!=goal or i==winner]
            _,x,_,z=sites[winner]
            start=max(h["spots"],key=lambda i:(sites[i][1]-x)**2+(sites[i][3]-z)**2)
            h["deadline"]=now+HUNT_TIME
            for pid in h["seen"]:
                if pid in room.players:
                    self.enqueue(room.players[pid],dict(type="hunt",event="go" if pid in h["players"] else "expired",
                        round=h["round"],area=area,goal=goal,start=start,spots=h["spots"],wait=HUNT_TIME))

    def move(self, p, data, *, bug_round=False):
        if not p.move_limit.take():
            return
        try:
            self.apply_move(p,data)
        except ValueError as exc:
            # Temporary minigame props and partial rig changes are not cosmetics.
            # Revalidate movement without forwarding the invalid visual data.
            if not bug_round or str(exc) not in ("Invalid cosmetics","Invalid accessory matrix size",
                                "Mismatched body matrices","Invalid head anchor","Invalid animation or visibility"):
                raise
            simple={k:v for k,v in data.items() if k not in
                    ("pose","appearance","world_pose","item_poses","head_x","head_y","head_z")}
            simple["animation"]=0
            self.apply_move(p,simple)

    def apply_move(self,p,data):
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
        line=data.get("line")
        if (visible and 100<=animation<=116 and isinstance(line,list) and len(line)==6
                and all(type(v) in (int,float) and abs(v)<=1200 for v in line)):
            p.state["line"]=line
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


    def bomb(self,room,p,data):
        now=time.monotonic()
        self.update_bombs(room,now)
        area=p.state["area"]
        def note(text):
            self.enqueue(p,dict(type="bomb",event="notice",text=text))
        if not p.hunt_limit.take():return
        if not p.public()["visible"] or data.get("area")!=area or area not in SITE_HASH and area!=4100:
            return note("Start Bomb Tag in Pupsville or on a treasure trail.")
        d=room.bombs.get(area)
        cmd=data.get("cmd")
        if cmd=="start":
            if d or area in room.hunts or area in room.derbies:return note("A minigame is already underway here.")
            if not p.start_limit.take():return note("Wait a minute before starting another game.")
            room.bombs[area]=dict(round=secrets.randbelow(2000000000)+1,deadline=now+20,
                name=p.nickname,seen=set(),players=[p.id],holder="",started=False)
            self.update_bombs(room,now)
            return
        if not d or data.get("round")!=d["round"]:return note("That invitation expired.")
        if cmd=="leave" and p.id in d["players"]:
            d["players"].remove(p.id)
            self.enqueue(p,dict(type="bomb",event="end",round=d["round"],text="You left Bomb Tag."))
            self.update_bombs(room,now)
        elif cmd=="join" and not d["started"] and p.id not in d["players"]:
            d["players"].append(p.id)
            self.enqueue(p,dict(type="bomb",event="joined",area=area,round=d["round"],wait=math.ceil(d["deadline"]-now)))

    def update_bombs(self,room,now):
        for area,d in list(room.bombs.items()):
            ids=d["players"]
            def send(pid,event,**kw):
                if pid in room.players:
                    self.enqueue(room.players[pid],dict(type="bomb",event=event,area=area,round=d["round"],**kw))
            for pid in list(d["seen"]):
                q=room.players.get(pid)
                if not q or not q.ws or q.state["area"]!=area or (pid in ids and now-q.moved_at>3):
                    d["seen"].discard(pid)
                    if pid in ids:ids.remove(pid)
                    send(pid,"end",text="You left Bomb Tag.")
            if not d["started"]:
                for q in room.players.values():
                    if q.id not in d["seen"] and q.ws and q.state["area"]==area and q.public()["visible"]:
                        d["seen"].add(q.id)
                        send(q.id,"joined" if q.id in ids else "invite",name=d["name"],wait=max(0,math.ceil(d["deadline"]-now)))
                if ids and now<d["deadline"]:continue
                for pid in d["seen"]-set(ids):send(pid,"end")
                d["seen"]=set(ids)
                if len(ids)<2:
                    for pid in ids:send(pid,"end",text="Bomb Tag needs at least two players.")
                    del room.bombs[area]
                    continue
                secrets.SystemRandom().shuffle(ids)
                d.update(started=True,holder=secrets.choice(ids),deadline=now+20,lock=now+1.2,blocked=None)
                for slot,pid in enumerate(ids):
                    send(pid,"go",slot=slot,holder=d["holder"],name=room.players[d["holder"]].nickname,count=len(ids),ms=20000)
                continue
            if len(ids)>1 and now>=d["deadline"] and d["holder"] in ids:
                out=d["holder"]
                ids.remove(out)
                d["seen"].discard(out)
                send(out,"end",text="Time's up! You're out of Bomb Tag.")
                for pid in ids:send(pid,"notice",text=room.players[out].nickname+" is out!")
                d["deadline"]=now+20
            if len(ids)<2:
                for pid in ids:send(pid,"end",text=room.players[pid].nickname+" won Bomb Tag!")
                del room.bombs[area]
                continue
            prev=d["holder"]
            if prev not in ids:
                d.update(holder=secrets.choice(ids),blocked=None,lock=now+1)
            elif now>=d["lock"]:
                a=room.players[prev].state
                def distance(pid):
                    b=room.players[pid].state
                    if not a["visible"] or not b["visible"] or abs(a["y"]-b["y"])>40:return math.inf
                    return math.hypot(a["x"]-b["x"],a["z"]-b["z"])
                if d["blocked"] not in ids or distance(d["blocked"])>85:d["blocked"]=None
                target=min((pid for pid in ids if pid not in (prev,d["blocked"])),key=distance,default=None)
                if target and distance(target)<=60:
                    d.update(holder=target,blocked=prev,lock=now+0.85)
            if d["holder"]!=prev:
                for pid in ids:send(pid,"pass",holder=d["holder"],name=room.players[d["holder"]].nickname,
                    count=len(ids),ms=max(0,round((d["deadline"]-now)*1000)))

    def bark(self,room,p,data):
        area=p.state["area"]
        if data.get("area")!=area or not p.public()["visible"] or not p.bark_limit.take():return
        for q in room.players.values():
            if q is p or not q.ws or area!=q.state["area"] or not q.public()["visible"]:continue
            distance=math.hypot(q.state["x"]-p.state["x"],q.state["z"]-p.state["z"])
            if distance<1400:self.enqueue(q,dict(type="bark",player=p.id,area=area,gain=round(110*(1-distance/1400))))

    def bug_caught(self,room,p,data):
        now=time.monotonic()
        area=p.state["area"]
        d=room.derbies.get(area)
        item=data.get("bug")
        if not (d and d.get("bugs") and d["started"] and d["started"]<=now<d["deadline"]
                and p.id in d["scores"] and data.get("round")==d["round"] and data.get("area")==area
                and type(item)==int and 5051<=item<=5100 and now-d["last"].get(p.id,-10)>=1):return
        d["last"][p.id]=now
        d["scores"][p.id]+=1
        self.standings(room,d)

    def derby(self,room,p,data):
        now=time.monotonic()
        self.update_derbies(room,now)
        area=p.state["area"]
        def note(text):
            self.enqueue(p,dict(type="derby",event="notice",text=text))
        if not p.hunt_limit.take():return
        bugs=data.get("bugs") is True
        if not p.public()["visible"] or data.get("area")!=area or area not in (BUG_AREAS if bugs else FISH_AREAS):
            return note("Visit a bug-catching area first." if bugs else "Visit a fishing area first.")
        d=room.derbies.get(area)
        cmd=data.get("cmd")
        if cmd=="start":
            if d or area in room.hunts or area in room.bombs:return note("A minigame is already underway here.")
            if not p.start_limit.take():return note("Wait a minute before starting another game.")
            room.derbies[area]=dict(bugs=bugs,round=secrets.randbelow(2000000000)+1,deadline=now+30,
                name=p.nickname,seen=set(),scores={p.id:0},started=0,last={})
            self.update_derbies(room,now)
            return
        if not d or bugs!=d.get("bugs",False) or data.get("round")!=d["round"]:return note("That invitation expired.")
        if cmd=="leave":
            d["scores"].pop(p.id,None)
            if d["started"] and d["scores"]:self.standings(room,d)
            self.enqueue(p,dict(type="derby",event="end",round=d["round"],text="You left the tournament."))
        elif cmd=="join" and not d["started"]:
            d["scores"][p.id]=0
            self.enqueue(p,dict(type="derby",bugs=d.get("bugs",False),event="joined",area=area,round=d["round"],wait=math.ceil(d["deadline"]-now)))

    def standings(self,room,d,final=False):
        scores={pid:n for pid,n in d["scores"].items() if pid in room.players}
        if not scores:return
        best=max(scores.values())
        leaders=[room.players[i].nickname for i,n in scores.items() if n==best]
        for pid,n in scores.items():
            rank=1+sum(other>n for other in scores.values())
            prize=([25,15,10][rank-1] if rank<=3 else 5) if n and final else 0
            summary=""
            if final:
                summary=(("No bugs caught!" if d.get("bugs") else "No fish caught!") if not best else
                         (leaders[0]+" wins" if len(leaders)==1 else str(len(leaders))+" tied for first")+f" with {best} pts!")
                summary+=f" You scored {n} pts and earned {prize} Woofs."
            self.enqueue(room.players[pid],dict(type="derby",event="end" if final else "score",
                round=d["round"],score=n,rank=rank,count=len(scores),reward=prize,text=summary))

    def update_derbies(self,room,now):
        for area,d in list(room.derbies.items()):
            scores=d["scores"]
            before=len(scores)
            for pid in list(d["seen"]):
                q=room.players.get(pid)
                if (q and q.ws is None and q.expires>now and d.get("bugs")
                        and pid in scores and q.state["area"]==area):
                    continue  # Reserve the same session's place during the reconnect grace period.
                if not q or not q.ws or q.state["area"]!=area:
                    d["seen"].discard(pid)
                    scores.pop(pid,None)
                    if q:self.enqueue(q,dict(type="derby",event="end",round=d["round"]))
            if not scores or (d["started"] and now>=d["deadline"]):
                if scores:self.standings(room,d,True)
                for pid in d["seen"]-scores.keys():
                    self.enqueue(room.players[pid],dict(type="derby",event="end",round=d["round"]))
                del room.derbies[area]
                continue
            if d["started"]:
                if before!=len(scores):self.standings(room,d)
                continue
            if now>=d["deadline"]:
                d.update(started=now,deadline=now+180)
                for pid in d["seen"]:
                    self.enqueue(room.players[pid],dict(type="derby",event="go" if pid in scores else "end",
                        round=d["round"],area=area,count=len(scores),wait=180))
                continue
            for q in room.players.values():
                if q.ws and q.state["area"]==area and q.id not in d["seen"] and q.public()["visible"]:
                    d["seen"].add(q.id)
                    self.enqueue(q,dict(type="derby",bugs=d.get("bugs",False),event="joined" if q.id in scores else "invite",
                        area=area,name=d["name"],round=d["round"],wait=math.ceil(d["deadline"]-now)))

    def caught(self,room,p,data):
        fish=data.get("fish")
        if type(fish)!=int or not 5001<=fish<=5050 or not p.fishing_at or time.monotonic()-p.fishing_at>5:
            return
        now=time.monotonic()
        d=room.derbies.get(p.state["area"])
        if (d and not d.get("bugs") and p.id in d["scores"] and d["started"] and d["started"]<=p.fishing_at
                and now<d["deadline"] and now-d["last"].get(p.id,-10)>=2):
            d["last"][p.id]=now
            d["scores"][p.id]+=FISH_POINTS[fish-5001]
            self.standings(room,d)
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
        self.enqueue(p, dict(type="welcome", bugs=1,barks=1,bomb=1,derby=1, hunts=1, proximity=1, protocol=PROTOCOL, player=p.id,
            code=room.code, room=room.listing(), host=room.host,
            members=[dict(id=x.id, nickname=x.nickname) for x in room.players.values()],
            history=list(room.history)))
        self.broadcast(room, dict(type="joined", player=p.id, nickname=p.nickname))
        now=time.monotonic()
        area=p.state["area"]
        d=room.derbies.get(area)
        if d and d.get("bugs") and p.id in d["scores"] and now<d["deadline"]:
            # Replay the existing protocol in order so even older clients rebuild their HUD.
            scores=d["scores"]
            wait=math.ceil(d["deadline"]-now)
            self.enqueue(p,dict(type="derby",event="joined",bugs=True,area=area,round=d["round"],wait=wait))
            if d["started"]:
                self.enqueue(p,dict(type="derby",event="go",round=d["round"],area=area,count=len(scores),wait=wait))
                n=scores[p.id]
                self.enqueue(p,dict(type="derby",event="score",round=d["round"],count=len(scores),
                                    score=n,rank=1+sum(v>n for v in scores.values())))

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
                    elif data.get("type")=="bark":
                        self.bark(room,p,data)
                    elif data.get("type")=="bug_caught":
                        self.bug_caught(room,p,data)
                    elif data.get("type")=="caught":
                        self.caught(room,p,data)
                    elif data.get("type")=="bomb":
                        self.bomb(room,p,data)
                    elif data.get("type")=="derby":
                        self.derby(room,p,data)
                    elif data.get("type")=="hunt":
                        self.hunt(room,p,data)
                    elif data.get("type") == "move":
                        d=room.derbies.get(p.state["area"])
                        if d and d.get("bugs") and p.id in d["scores"]:
                            self.move(p,data,bug_round=True)
                        else:
                            self.move(p,data)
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
            p.expires = time.monotonic() + RECONNECT_SECONDS
            self.update_derbies(room,time.monotonic())
            for h in room.hunts.values():
                h["players"].discard(p.id)
                h["seen"].discard(p.id)
            p.audio.clear()
            p.listening = False
            p.state["visible"] = False
            self.broadcast(room, dict(type="disconnected", player=p.id))
        return ws

    async def ticks(self):
        tick = 0
        deadline = time.monotonic()
        while True:
            tick += 1
            for room in list(self.rooms.values()):
                if room.bombs:self.update_bombs(room,time.monotonic())
                if room.derbies:self.update_derbies(room,time.monotonic())
                if room.hunts:self.update_hunts(room,time.monotonic())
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
        return web.json_response(dict(ok=True, protocol=PROTOCOL, single_treasure=True, bug_resume=1, bugs=1,barks=1,bomb=1,derby=1))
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
