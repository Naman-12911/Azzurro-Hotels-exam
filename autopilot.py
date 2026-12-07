#!/usr/bin/env python3
"""
Hotel autopilot - runs a 20-room hotel by itself through the hotel system's API.

What it does, every half second:
  1. Reads new events (bookings, arrivals, check-outs, messages, notices).
  2. Gives every arriving guest a free, clean, suitable room (pre-assigning shortly
     before arrival), following booking comments.
  3. Sends the 2 cleaners to dirty, empty rooms - rooms needed soonest first.
  4. Answers guest messages (safety first), books repairs, escalates refunds/safety.
  5. Handles the mid-day notice: reads it, applies what it can automatically,
     and prints it loudly so you can act by hand from the console.

Run:
    export HOTEL_API_KEY=your-key
    python3 autopilot.py
Optional AI (better reading of comments, messages and the notice):
    export ANTHROPIC_API_KEY=your-anthropic-key

Only the Python standard library is used (Python 3.8+).
Type `help` while it runs to see console commands.
"""
from __future__ import annotations

import argparse
import json
import os
import queue
import re
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

DEFAULT_BASE = "https://ai-interview.azzurrohotels.com:3007/api/hotel/v1"
SIZE = {"single": 1, "double": 2, "family": 3}
SIZE_NAME = {1: "single", 2: "double", 3: "family"}
TOPICS = ["room_problem", "noise", "late_arrival", "early_checkin", "refund",
          "lost_property", "safety", "question"]
CLEAN_MIN, REPAIR_MIN, GUEST_WAIT_MIN = 30, 45, 30
CLEAN_DEADLINE_MIN = 4 * 60


# --------------------------------------------------------------------------- utilities
def parse_time(v) -> int | None:
    """Hotel time -> minutes since midnight. Accepts '09:15', '2026-01-01T09:15:00', 555."""
    if v is None or v == "":
        return None
    if isinstance(v, (int, float)):
        return int(v) if v <= 48 * 60 else None
    s = str(v)
    m = re.search(r"T(\d{1,2}):(\d{2})", s) or re.search(r"(\d{1,2}):(\d{2})", s)
    return int(m.group(1)) * 60 + int(m.group(2)) if m else None


def hhmm(m) -> str:
    return "--:--" if m is None else f"{int(m) // 60:02d}:{int(m) % 60:02d}"


def first_list(payload, *keys, _depth=0):
    """Find the list of records in an API answer, whatever its shape:
    a bare list, {"rooms": [...]}, {"report": {"bookings": [...]}}, or {"B12": {...}, "B13": {...}}."""
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict) or _depth > 3:
        return []
    for k in keys:
        v = payload.get(k)
        if isinstance(v, list):
            return v
        if isinstance(v, dict):
            found = first_list(v, *keys, _depth=_depth + 1)
            if found:
                return found
            if v and all(isinstance(x, dict) for x in v.values()):
                return [{"booking_id": kk, "room": kk, **vv} if not (vv.get("booking_id") or vv.get("room") or vv.get("id"))
                        else vv for kk, vv in v.items()]
    for v in payload.values():
        if isinstance(v, list) and (not v or isinstance(v[0], dict)):
            return v
    for v in payload.values():
        if isinstance(v, dict):
            found = first_list(v, *keys, _depth=_depth + 1)
            if found:
                return found
    return []


def all_booking_rows(payload, _depth=0) -> list:
    """Collect booking records from every list in the answer (e.g. {"in_house": [...], "arrivals": [...]})."""
    out = []
    if _depth > 4:
        return out
    if isinstance(payload, list):
        for x in payload:
            if isinstance(x, dict) and any(k in x for k in ("booking_id", "bookingId", "booking")):
                out.append(x)
            elif isinstance(x, (dict, list)):
                out.extend(all_booking_rows(x, _depth + 1))
    elif isinstance(payload, dict):
        if payload and all(isinstance(v, dict) for v in payload.values()) and \
                any("room_type" in v or "guest" in v for v in payload.values()):
            for k, v in payload.items():  # {"B12": {...}, "B13": {...}}
                out.append({"booking_id": k, **v} if "booking_id" not in v else v)
            return out
        for k, v in payload.items():
            if isinstance(v, (list, dict)):
                out.extend(all_booking_rows(v, _depth + 1))
    return out


ALIASES = {  # other names the old system might use for the same booking field
    "booking_id": ("booking_id", "bookingId", "booking", "id", "reference", "ref"),
    "guest": ("guest", "guest_name", "guestName", "name", "customer"),
    "room_type": ("room_type", "roomType", "type", "booked_type", "requested_type", "category"),
    "arrival_time": ("arrival_time", "arrivalTime", "arrival", "arrives_at", "eta", "expected_arrival"),
    "checkout_due": ("checkout_due", "checkoutDue", "checkout", "departure", "departure_time"),
    "step_free": ("step_free", "stepFree", "accessible", "accessibility", "wheelchair"),
    "children": ("children", "kids", "num_children"),
    "comment": ("comment", "comments", "note", "notes", "request", "special_request", "special_requests"),
}


def normalise_booking(raw: dict) -> dict:
    out = dict(raw)
    for std, names in ALIASES.items():
        if std in raw:
            continue
        for n in names:
            if n in raw:
                out[std] = raw[n]
                break
    g = out.get("guest")
    if isinstance(g, dict):  # {"guest": {"name": ..., "step_free": ...}}
        for k, v in g.items():
            out.setdefault(k, v)
        out["guest"] = g.get("name") or g.get("full_name") or " ".join(
            str(g.get(k, "")) for k in ("first_name", "last_name")).strip() or str(g)
    return out


BOOKING_FIELDS = {"guest", "room_type", "children", "step_free", "nights", "status", "room", "comment",
                  "arrival_time", "checkout_due"}
NEW_KEYS = ("new", "to", "after", "value", "new_value", "current")


def _new_value(v):
    if isinstance(v, dict):
        for k in NEW_KEYS:
            if k in v:
                return v[k]
    return v


def extract_changes(data: dict) -> dict:
    """booking.changed can say what changed in many shapes. Return {field: new value}."""
    ch: dict = {}
    for k in ("booking", "after", "current", "updated", "data"):  # a full copy of the booking
        if isinstance(data.get(k), dict):
            ch.update(normalise_booking(data[k]))
    for k in ("changes", "changed", "diff", "updates", "fields"):
        c = data.get(k)
        if isinstance(c, dict):
            for kk, vv in c.items():
                ch[kk] = _new_value(vv)
        elif isinstance(c, list):
            for item in c:
                if isinstance(item, dict):
                    f = item.get("field") or item.get("key") or item.get("attribute") or item.get("name")
                    if f:
                        ch[str(f)] = _new_value(item)
    f = data.get("field") or data.get("key") or data.get("attribute")
    if f:
        ch[str(f)] = _new_value({k: data[k] for k in NEW_KEYS if k in data})
    flat = normalise_booking({k: v for k, v in data.items() if k not in ("booking_id",)})
    for k, v in flat.items():
        if k in BOOKING_FIELDS:
            ch[k] = _new_value(v)
    ch = normalise_booking(ch)
    return {k: v for k, v in ch.items() if k in BOOKING_FIELDS or k in ("arrival", "checkout")}


def norm_type(v) -> str | None:
    t = str(v or "").lower()
    if "fam" in t or "suite" in t:
        return "family"
    if "doub" in t or "twin" in t:
        return "double"
    if "sing" in t:
        return "single"
    return None


def room_type_of(room: str, given=None) -> str:
    if given and str(given).lower() in SIZE:
        return str(given).lower()
    last = str(room)[-1:]
    return {"1": "single", "2": "single", "3": "double", "4": "double", "5": "family"}.get(last, "single")


def floor_of(room: str, given=None) -> int:
    try:
        return int(given)
    except (TypeError, ValueError):
        return int(str(room)[0]) if str(room)[:1].isdigit() else 0


class Log:
    def __init__(self, folder: str):
        os.makedirs(folder, exist_ok=True)
        stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        self.path = os.path.join(folder, f"run-{stamp}.log")
        self.text = open(self.path, "a", encoding="utf-8")
        self.raw = open(os.path.join(folder, f"api-{stamp}.jsonl"), "a", encoding="utf-8")
        self.lock = threading.Lock()
        self.hotel_time = None

    def __call__(self, msg: str, level: str = "INFO") -> None:
        line = f"{datetime.now():%H:%M:%S} [hotel {hhmm(self.hotel_time)}] {level:<6} {msg}"
        with self.lock:
            print(line, flush=True)
            self.text.write(line + "\n")
            self.text.flush()

    def api(self, rec: dict) -> None:
        with self.lock:
            self.raw.write(json.dumps(rec, ensure_ascii=False) + "\n")
            self.raw.flush()


# --------------------------------------------------------------------------- API client
class Api:
    """Careful client: global rate limit, timeouts, retries with back-off on 429/5xx/network."""

    def __init__(self, base: str, key: str, log: Log, rps: float = 4.0, insecure: bool = False):
        self.base = base.rstrip("/")
        self.key = key
        self.log = log
        self.gap = 1.0 / rps
        self.next_at = 0.0
        self.lock = threading.Lock()
        self.extra_headers: dict = {}
        self.ctx = ssl._create_unverified_context() if insecure else None
        self.hotel_time: int | None = None
        self.calls = 0
        self.errors = 0

    def set_rps(self, rps: float) -> None:
        self.gap = 1.0 / max(0.2, float(rps))

    def _throttle(self) -> None:
        with self.lock:
            now = time.monotonic()
            wait = self.next_at - now
            self.next_at = max(now, self.next_at) + self.gap
        if wait > 0:
            time.sleep(wait)

    def call(self, method: str, path: str, body=None, tries: int = 4):
        """Returns (ok, payload). payload carries _status on failure."""
        url = self.base + path
        data = json.dumps(body).encode() if body is not None else None
        status, payload, err = None, {}, None
        for attempt in range(1, tries + 1):
            self._throttle()
            headers = {"Authorization": f"Bearer {self.key}", "Accept": "application/json",
                       "Content-Type": "application/json", **self.extra_headers}
            req = urllib.request.Request(url, data=data, method=method, headers=headers)
            status, raw, err = None, "", None
            try:
                with urllib.request.urlopen(req, timeout=15, context=self.ctx) as r:
                    status, raw = r.status, r.read().decode("utf-8", "replace")
            except urllib.error.HTTPError as e:
                status = e.code
                try:
                    raw = e.read().decode("utf-8", "replace")
                except Exception:
                    raw = ""
            except Exception as e:  # timeout, connection reset, DNS ...
                err = repr(e)
            try:
                payload = json.loads(raw) if raw.strip() else {}
            except ValueError:
                payload = {"_raw": raw[:300]}
            self.calls += 1
            self.log.api({"t": time.time(), "method": method, "path": path, "body": body,
                          "status": status, "error": err, "attempt": attempt,
                          "answer": payload if path.startswith(("/assign", "/clean", "/repair", "/reply", "/status", "/bookings"))
                          or (status or 0) >= 400 else "(ok)"})
            if isinstance(payload, dict) and "hotel_time" in payload:
                t = parse_time(payload["hotel_time"])
                if t is not None:
                    self.hotel_time = self.log.hotel_time = t
            if status and 200 <= status < 300:
                return True, payload
            self.errors += 1
            if status is None or status == 429 or status >= 500:
                time.sleep(min(6.0, 0.6 * 2 ** (attempt - 1)))
                continue
            break  # 4xx other than 429: retrying won't help
        if not isinstance(payload, dict):
            payload = {"_payload": payload}
        return False, {**payload, "_status": status, "_error": err}


# --------------------------------------------------------------------------- optional AI
class Brain:
    """Optional helper that asks Claude to read free text. Always has a rule-based fallback."""

    def __init__(self, key: str | None, model: str, log: Log):
        self.key, self.model, self.log = key, model, log
        self.pool = ThreadPoolExecutor(max_workers=3) if key else None

    @property
    def on(self) -> bool:
        return self.pool is not None

    def ask_json(self, system: str, user: str, max_tokens: int = 500) -> dict:
        body = {"model": self.model, "max_tokens": max_tokens, "system": system,
                "messages": [{"role": "user", "content": user}]}
        req = urllib.request.Request(
            "https://api.anthropic.com/v1/messages", data=json.dumps(body).encode(), method="POST",
            headers={"x-api-key": self.key, "anthropic-version": "2023-06-01",
                     "content-type": "application/json"})
        with urllib.request.urlopen(req, timeout=20) as r:
            out = json.loads(r.read())
        text = "".join(b.get("text", "") for b in out.get("content", []) if b.get("type") == "text")
        m = re.search(r"\{.*\}", text, re.S)
        if not m:
            raise ValueError("no JSON in AI answer")
        return json.loads(m.group(0))

    def submit(self, fn, *args):
        if not self.pool:
            return None
        def safe():
            try:
                return fn(*args)
            except Exception as e:
                self.log(f"AI call failed, using rules instead: {e!r}", "WARN")
                return None
        return self.pool.submit(safe)


COMMENT_PROMPT = """You read hotel booking comments and turn them into room requirements.
Rooms: 20 rooms on floors 1-4 (room 304 is floor 3). Types: single < double < family.
Floor 1 is the only step-free floor. Reply with JSON only:
{"needs_floor_1": bool,            // accessibility: wheelchair, can't use stairs, mobility, pram etc.
 "min_room_type": "single"|"double"|"family"|null,   // only if the comment means they need a bigger room than booked
 "required_floors": [int],         // floors the guest explicitly needs/asks for, else []
 "preferred_floors": [int],        // softer wishes, e.g. quiet -> higher floors
 "avoid_floors": [int],
 "preferred_rooms": [string],      // specific room numbers they ask for
 "same_floor_as": [string],        // names or booking ids of other guests they want to be near
 "summary": "short plain-English summary"}
Ignore comments that don't affect which room suits them (diet, flowers, birthdays...)."""

MESSAGE_PROMPT = """You triage guest messages for a hotel. Topics (pick EVERY one that applies):
room_problem (something in the room broken/not working/dirty), noise, late_arrival, early_checkin,
refund (wants money back / compensation / a charge reversed), lost_property,
safety (someone could get hurt: fire, smoke, gas, electrics, injury, flood, broken glass, medical...),
question (asks for information).
Reply with JSON only:
{"topics": [..], "repair_needed": bool, "repair_room": "room number mentioned or null",
 "wants_room_move": bool, "answer_to_question": "one or two short sentences answering any general
 question, or empty. Never promise refunds, discounts, compensation, free things, room changes or exact times."}"""

NOTICE_PROMPT = """You help an automated hotel manager act on an urgent notice. Hotel: rooms 101-105, 201-205,
301-305, 401-405 (floor = first digit). 2 cleaners, 1 repair person. Reply with JSON only:
{"block_rooms": [string], "block_floors": [int],       // rooms/floors that must not be given to guests
 "move_guests_out": bool,                                // guests currently in those rooms must be moved
 "cleaners": int|null, "repair_available": bool|null,    // staff changes
 "max_requests_per_second": number|null,
 "assign": [{"booking_id": string, "room": string}],     // explicit assignments demanded
 "clean_rooms": [string], "repair_rooms": [string],
 "deadline": "HH:MM"|null,
 "manual_steps": "anything the program cannot do by itself, in one or two sentences"}"""


# --------------------------------------------------------------------------- rules (no AI needed)
def rx(p):
    return re.compile(p, re.I)


# A few common words in Spanish, French, German, Italian and Portuguese, so non-English messages still work
FOREIGN = {
    "safety": r"fuego|incendio|humo|sangre|herid|peligro|quemad|feu|fumée|fumee|sang|blessé|blesse|danger|brûl|"
              r"feuer|rauch|blut|verletzt|gefahr|brand|fumo|ferit|pericolo|fogo|fumaça|ferido|perigo|socorro|hilfe|aiuto",
    "room_problem": r"no funciona|roto|rota|averiad|ducha|grifo|aire acondicionado|calefacci|ne marche pas|"
                    r"ne fonctionne pas|cassé|casse|en panne|douche|chauffage|climatisation|kaputt|funktioniert nicht|"
                    r"geht nicht|dusche|heizung|klimaanlage|non funziona|rotto|doccia|riscaldamento|não funciona|"
                    r"nao funciona|quebrad|chuveiro|poca agua|sin agua|pas d'eau|kein wasser|agua caliente|eau chaude",
    "noise": r"ruido|ruidos|bruit|bruyant|lärm|laerm|laut|rumore|barulho",
    "refund": r"reembolso|devolución|devolucion|mi dinero|remboursement|rembourser|erstattung|geld zurück|"
              r"geld zurueck|rimborso|reembolso",
    "lost_property": r"perdí|perdi|olvidé|olvide|perdu|oublié|oublie|verloren|vergessen|perso|dimenticat|esqueci",
    "late_arrival": r"llegaré tarde|llegare tarde|retrasad|en retard|verspät|verspaet|in ritardo|atrasad",
    "early_checkin": r"llegar temprano|llegamos temprano|antes del check|arriver tôt|plus tôt|früher|frueher|prima del check",
}
MSG_RULES = {
    "safety": rx(r"\b(fire|smoke|smoking|burn(ing|t)|gas|spark|sparks|sparking|electric(al)? shock|shocked|"
                 r"exposed wire|bare wire|live wire|injur(ed|y)|hurt|bleed(ing)?|blood|fell|fallen|slipp(ed|ery)|"
                 r"broken glass|shattered|danger(ous)?|unsafe|emergency|carbon monoxide|faint(ed)?|chest pain|"
                 r"can'?t breathe|allergic reaction|ambulance|unconscious|flood(ing|ed)?|collapsed?|trapped|"
                 r"choking|scald(ed)?|cut (my|his|her|their)|poison)"),
    "room_problem": rx(r"(broken|not working|doesn'?t work|does not work|won'?t (turn|work|open|close|flush|lock)|"
                       r"stopped working|\bleak|leaking|dripping|no hot water|only cold water|air ?con|\bac\b|"
                       r"heating|heater|radiator|toilet|shower|\bsink\b|\btap\b|faucet|\blights?\b|bulb|\btv\b|"
                       r"television|remote|wi-?fi|internet|\block\b|key ?card|window|blinds?|curtains?|fridge|"
                       r"kettle|mou?ld|bad smell|smells|stain|dirty|bed is|mattress|clogged|blocked|flush|"
                       r"no power|socket|plug|cockroach|bugs?|insects?|ants)"),
    "noise": rx(r"\b(noise|noisy|loud|music|party|partying|shouting|yelling|banging|drilling|construction|"
                r"snoring|thin walls|racket)\b|can'?t sleep"),
    "late_arrival": rx(r"(arriv\w* late|late arrival|running late|be late|delayed|delay|after (9|10|11|midnight)"
                       r"|missed (my|our|the) (flight|train|bus)|get (there|in) late|stuck in traffic|"
                       r"late (flight|train)|arrive (around|at) (9|10|11)\s*pm|late tonight|late check.?in)"),
    "early_checkin": rx(r"(early check.?in|check.?in early|check in before|before (the )?check.?in|"
                        r"(into|in) (the|our|my) room (a )?(couple|few|bit|little|two|2|an hour|hours?).{0,20}(before|early)|"
                        r"get (into|in) (the|our|my) room early|arriv\w* early|early arrival|"
                        r"earlier than|room (be )?ready early|get (in|the room) early|in the morning.*(room|check)|"
                        r"(arriv\w*|land\w*|there) (at|by|around) ([6-9]|10|11|12)\s*(am|:\d\d)?\b(?!\s*pm))"),
    "refund": rx(r"(refund|money back|reimburs|compensat|charged (me )?twice|double charged|overcharg|"
                 r"discount|pay(ing)? back|credit (it )?back|want (my|our) money|get (my|our) money|"
                 r"shouldn'?t (have to )?pay|not paying|chargeback)"),
    "lost_property": rx(r"(\blost\b|left (my|our|a|the|behind)|forgot|\bmissing\b|can'?t find|cannot find|"
                        r"lost property|lost and found)"),
}
# things the repair person fixes (a dirty or smelly room is a cleaning/front-desk issue, not a repair)
REPAIR_RX = rx(r"(broken|not working|doesn'?t work|does not work|won'?t (turn|work|open|close|flush|lock)|"
               r"stopped working|keeps (dropping|turning off|failing)|flicker|\bleak|leaking|dripping|no hot water|"
               r"only cold water|clogged|blocked (toilet|sink|drain)|no power|sparks?|exposed wire|smoke from|"
               r"(air ?con|\bac\b|heating|heater|radiator|toilet|shower|tap|light|tv|remote|lock|key ?card|"
               r"window|fridge|kettle|socket)\b.{0,30}(broken|not|won'?t|doesn'?t|stuck|cold|hot|loose))")
QUESTION_RX = rx(r"(\?|^\s*(what|when|where|how|is|are|do|does|can|could|may|will|would)\b|"
                 r"\b(parking|breakfast|what time|opening hours|is there|do you have|wifi password|"
                 r"check.?out time|airport|taxi)\b)")
MOVE_RX = rx(r"(move (us|me|rooms?)|change (my |our )?rooms?|different room|another room|new room|"
              r"switch rooms?|swap rooms?)")
ROOM_RX = re.compile(r"\b([1-4]0[1-5])\b")

C_FLOOR1 = rx(r"(wheelchair|mobility|can'?t (do|manage|climb|use|take|walk up) (the )?stairs|cannot (climb|use|manage|do) "
              r"(the )?stairs|no stairs|step.?free|crutch|walking frame|walker|zimmer|disabled|disability|"
              r"(knee|hip|leg|foot|back) (surgery|operation|replacement|injury)|broken (leg|ankle|foot)|"
              r"ground floor|bottom floor|lowest floor|pram|pushchair|stroller|elderly|frail|bad knees?)")
C_NOT_LOW = rx(r"(not (on )?(the )?(ground|first|1st|bottom|lowest) floor|no ground floor|above (the )?ground)")
C_TOP = rx(r"(top floor|highest floor)")
C_HIGH = rx(r"(high(er)? floor|upper floor|up high|(good|nice|best) view|far from the street)")
C_QUIET = rx(r"(quiet|light sleeper|away from (the )?(lift|elevator|bar|street|noise|reception))")
C_FAMILY = rx(r"(extra bed|(two|2) extra|family of (4|four|5|five|6|six)|(3|three|4|four) (kids|children)|"
              r"bunk|sofa.?bed|room for (4|four|5|five)|(4|four|5|five) of us|need (the )?(family|bigger|largest) room|"
              r"family room)")
C_DOUBLE = rx(r"(cot|crib|baby|infant|double bed|two beds|twin beds|my (wife|husband|partner)|"
              r"with my (wife|husband|partner|girlfriend|boyfriend|fianc)|couple|two of us|(2|two) (people|adults)|"
              r"need a double|double room)")
C_BIGGER = rx(r"(bigger|larger|wider|more space|more room|extra space)\b.{0,25}(bed|room)|"
               r"(bed|room)\b.{0,25}(bigger|larger)|than (i|we) booked|"
               r"(is|are|will be) (now )?(joining|coming|travelling|staying) (me|us|with)|"
               r"(joining|joins) (me|us)|one more (person|guest|adult)|extra (person|guest|adult)|"
               r"(now|also) (be )?(two|three|four|2|3|4) of us")
C_NOT_HIGH = rx(r"(scared|afraid|fear) of heights|vertigo|nothing above (the )?(first|1st|ground|second|2nd|third|3rd)|"
                r"(low|lower) floor|not (too )?high")
C_FLOOR_N = rx(r"(?:floor\s*([1-4])|([1-4])(?:st|nd|rd|th)\s*floor)")


FOREIGN_RX = {t: rx(p) for t, p in FOREIGN.items()}
FOREIGN_REPAIR = rx(r"no funciona|roto|rota|averiad|ne marche pas|ne fonctionne pas|cassé|en panne|kaputt|"
                    r"funktioniert nicht|geht nicht|non funziona|rotto|não funciona|nao funciona|quebrad|poca agua|"
                    r"sin agua|pas d'eau|kein wasser")


def rule_message(text: str) -> dict:
    topics = [t for t, r in MSG_RULES.items() if r.search(text) or (t in FOREIGN_RX and FOREIGN_RX[t].search(text))]
    if "lost_property" in topics and rx(r"lost (power|electricity|signal|connection|wi-?fi)").search(text):
        topics.remove("lost_property")
    if QUESTION_RX.search(text) and (not topics or rx(r"\b(what time|when is|where (is|can|do)|is there|do you have|parking|"
                                                       r"wifi password|check.?out time|how do i)\b").search(text)):
        topics.append("question")
    if not topics:
        topics = ["question"]
    room = ROOM_RX.search(text)
    return {"topics": topics,
            "repair_needed": bool(REPAIR_RX.search(text)) or bool(FOREIGN_REPAIR.search(text)) or ("safety" in topics and bool(
                rx(r"(wire|socket|plug|spark|leak|flood|gas|smoke|glass|electric|ceiling|burn)").search(text))),
            "repair_room": room.group(1) if room else None,
            "wants_room_move": bool(MOVE_RX.search(text)),
            "answer_to_question": ""}


# --------------------------------------------------------------------------- the hotel brain
class Need:
    """What a room must (hard), should (strong) and could (soft) be for one booking."""

    def __init__(self):
        self.min_size = 1            # hard: booked type
        self.floors: set | None = None   # hard: allowed floors (step-free => {1})
        self.strong_size = 0         # comment says they need at least this
        self.strong_floors: set | None = None
        self.prefer_floors: set = set()
        self.avoid_floors: set = set()
        self.prefer_rooms: set = set()
        self.near: set = set()       # booking ids to be on the same floor as
        self.soft_size = 0           # children -> a bigger room if spare
        self.why: list = []
        self.unknown_type = False

    def describe(self) -> str:
        bits = ["type UNKNOWN - biggest room preferred" if self.unknown_type else
                f"min {SIZE_NAME[max(self.min_size, self.strong_size)]}"]
        if self.floors:
            bits.append(f"floor in {sorted(self.floors)} (must)")
        if self.strong_floors:
            bits.append(f"floor in {sorted(self.strong_floors)} (asked)")
        if self.prefer_floors:
            bits.append(f"prefers floor {sorted(self.prefer_floors)}")
        if self.prefer_rooms:
            bits.append(f"asked for room {sorted(self.prefer_rooms)}")
        if self.near:
            bits.append(f"same floor as {sorted(self.near)}")
        return ", ".join(bits)


class Hotel:
    def __init__(self, api: Api, brain: Brain, log: Log, args):
        self.api, self.brain, self.log, self.args = api, brain, log, args
        self.rooms: dict[str, dict] = {}
        self.bookings: dict[str, dict] = {}
        self.after = 0
        self.finished = False
        self.paused = False
        self.cleaners = 2
        self.repair_available = True
        self.blocked: set[str] = set()
        self.blocked_floors: set[int] = set()
        self.evacuate = False
        self.clean_blocked = True
        self.preassign_refused = 0
        self.bookings_logged = False
        self.page_param: str | None = None
        self.notice_clean: set = set()
        self.block_until: dict = {}
        self.seen_events: set = set()
        self.notices: list[dict] = []
        self.claimed: dict[str, str] = {}        # room -> booking id we put there
        self.dirty_since: dict[str, int] = {}
        self.clean_pending: dict[str, float] = {}  # room -> real time we sent a cleaner
        self.clean_retry_at: dict[str, float] = {}
        self.repair_q: list[dict] = []
        self.repair_busy_since: int | None = None
        self.repair_room: str | None = None
        self.broken: set[str] = set()
        self.messages: dict[str, dict] = {}
        self.assign_retry_at: dict[str, float] = {}
        self.stats = {k: 0 for k in ["assigned", "preassigned", "moved", "cleans", "repairs", "replies",
                                     "escalated", "guests_left_waiting"]}
        self.last_rooms = self.last_bookings = self.last_status = 0.0
        self.last_bookings_hour = None
        self.last_dash_hour = None
        self.console: queue.Queue = queue.Queue()

    # ---------------------------------------------------------------- time
    @property
    def now(self) -> int:
        return self.api.hotel_time if self.api.hotel_time is not None else 6 * 60

    # ---------------------------------------------------------------- reading state
    def refresh_rooms(self) -> None:
        ok, p = self.api.call("GET", "/rooms")
        if not ok:
            return
        self.last_rooms = time.monotonic()
        for r in first_list(p, "rooms"):
            rid = str(r.get("room", r.get("number", r.get("id"))))
            prev = self.rooms.get(rid, {})
            room = {"raw": r.get("room", r.get("number", r.get("id"))), "id": rid,
                    "floor": floor_of(rid, r.get("floor")), "type": room_type_of(rid, r.get("type")),
                    "occupied_by": None if r.get("occupied_by") in (None, "", 0, False) else str(r.get("occupied_by")),
                    "clean": bool(r.get("clean")), "cleaner_inside": bool(r.get("cleaner_inside"))}
            if not room["clean"] and not room["occupied_by"] and rid not in self.dirty_since:
                self.dirty_since[rid] = self.now
            if room["clean"]:
                self.dirty_since.pop(rid, None)
                self.clean_pending.pop(rid, None)
            if room["cleaner_inside"]:
                self.clean_pending.setdefault(rid, time.monotonic())
            room["size"] = SIZE[room["type"]]
            self.rooms[rid] = {**prev, **room}
            # the system's own view wins for occupancy
            if room["occupied_by"]:
                self.claimed[rid] = room["occupied_by"]

    def refresh_bookings(self) -> None:
        """Read the whole bookings report. It comes in pages ({"page": 1, "pages": 3, ...})."""
        ok, p = self.api.call("GET", "/bookings")
        if not ok:
            return
        self.last_bookings = time.monotonic()
        self.last_bookings_hour = self.now // 60
        rows = list(all_booking_rows(p) or first_list(p, "bookings", "report", "data", "items", "results"))
        pages = 1
        if isinstance(p, dict):
            try:
                pages = int(p.get("pages") or p.get("total_pages") or p.get("page_count") or 1)
            except (TypeError, ValueError):
                pages = 1
        for page in range(2, min(pages, 20) + 1):
            got = None
            for param in ([self.page_param] if self.page_param else ["page", "p", "page_number"]):
                ok2, p2 = self.api.call("GET", f"/bookings?{param}={page}")
                if not ok2:
                    continue
                if isinstance(p2, dict) and str(p2.get("page", page)) != str(page):
                    continue  # this parameter name was ignored - try the next one
                self.page_param = param
                got = p2
                break
            if got is None:
                self.log(f"Could not read bookings page {page} of {pages}.", "WARN")
                continue
            rows += all_booking_rows(got) or first_list(got, "bookings", "report", "data", "items", "results")
        for raw in rows:
            self.merge_booking(raw, from_report=True)
        if not self.bookings_logged:
            self.bookings_logged = True
            shape = {k: (f"list of {len(v)}" if isinstance(v, list) else type(v).__name__)
                     for k, v in p.items()} if isinstance(p, dict) else type(p).__name__
            self.log(f"Bookings report: {len(rows)} bookings read from {pages} page(s). Report layout: {shape}. "
                     f"First one: {json.dumps(rows[0] if rows else p, default=str)[:300]}", "INFO" if rows else "WARN")

    def merge_booking(self, raw: dict, from_report: bool = False) -> dict | None:
        if not isinstance(raw, dict):
            return None
        raw = normalise_booking(raw)
        bid_raw = raw.get("booking_id", raw.get("id"))
        if bid_raw is None:
            return None
        bid = str(bid_raw)
        b = self.bookings.get(bid)
        new = b is None
        if new:
            b = self.bookings[bid] = {"id": bid, "raw_id": bid_raw, "state": "booked", "room": None,
                                      "comment": "", "children": 0, "step_free": False,
                                      "room_type": None, "arrival": None, "event_fields": set()}
        for k, v in raw.items():
            if from_report and k in b["event_fields"]:
                continue  # the report is hourly - newer event data wins
            if k in ("arrival_time", "arrival"):
                t = parse_time(v)
                if t is not None:
                    b["arrival"] = t
            elif k == "checkout_due":
                b["checkout_due"] = parse_time(v)
            elif k == "room":
                if v not in (None, "", 0):
                    b["room"] = str(v)
            elif k == "room_type":
                if norm_type(v):
                    b["room_type"] = norm_type(v)
            elif k == "step_free":
                b["step_free"] = bool(v) and str(v).lower() not in ("false", "0", "no")
            elif k == "children":
                try:
                    b["children"] = int(v or 0)
                except (TypeError, ValueError):
                    b["children"] = 0
            elif k == "status":
                b["report_status"] = str(v).lower()
                s = str(v).lower()
                if "cancel" in s:
                    b["state"] = "cancelled"
                elif ("checked_out" in s or "departed" in s) and b["state"] != "cancelled":
                    b["state"] = "checked_out"
                elif s in ("arrived", "checked_in", "staying", "in_house", "in-house") and b["state"] == "booked":
                    b["state"] = "staying" if b.get("room") else "arrived"
            elif k == "comment":
                if (v or "") != b.get("comment"):
                    b["comment"] = v or ""
                    b.pop("ai_need", None)
            else:
                b[k] = v
            if not from_report:
                b["event_fields"].add(k)
        if b["state"] == "arrived" and b.get("room"):
            b["state"] = "staying"
        if b.get("comment") and "ai_need" not in b and self.brain.on:
            b["ai_need"] = self.brain.submit(self.ai_comment, b["comment"], b.get("guest", ""))
        if new and not from_report:
            self.log(f"New booking {bid}: {b.get('guest', '?')}, {b['room_type'] or 'type unknown'}"
                     f"{', step-free' if b['step_free'] else ''}{', children ' + str(b['children']) if b['children'] else ''}"
                     f", arriving {hhmm(b['arrival'])}" + (f' - comment: "{b["comment"]}"' if b["comment"] else ""))
        return b

    def ai_comment(self, comment: str, guest: str) -> dict | None:
        others = [f"{x['id']}: {x.get('guest', '')}" for x in self.bookings.values()][:60]
        return self.brain.ask_json(COMMENT_PROMPT, f"Guest: {guest}\nComment: {comment}\nOther bookings: {others}")

    # ---------------------------------------------------------------- what suits a booking
    def need_for(self, b: dict) -> Need:
        n = Need()
        n.min_size = SIZE.get(b.get("room_type") or "", 1)
        if not b.get("room_type"):
            n.unknown_type = True  # we don't know what they booked: a bigger room is always allowed
            n.why.append("room type unknown")
        if b.get("step_free"):
            n.floors = {1}
            n.why.append("step_free")
        kids = b.get("children") or 0
        if kids >= 2:
            n.soft_size = 3
        elif kids == 1:
            n.soft_size = 2
        text = (b.get("comment") or "").strip()
        if not text:
            return n
        ai = None
        fut = b.get("ai_need")
        if fut is not None and fut.done():
            ai = fut.result()
        if ai:
            if ai.get("needs_floor_1"):
                n.floors = {1}
            mt = (ai.get("min_room_type") or "").lower()
            if mt in SIZE:
                n.strong_size = SIZE[mt]
            req = {int(f) for f in ai.get("required_floors") or [] if str(f).isdigit() and 1 <= int(f) <= 4}
            if req and not n.floors:
                n.strong_floors = req
            n.prefer_floors = {int(f) for f in ai.get("preferred_floors") or [] if str(f).isdigit()}
            n.avoid_floors = {int(f) for f in ai.get("avoid_floors") or [] if str(f).isdigit()}
            n.prefer_rooms = {str(r) for r in ai.get("preferred_rooms") or []}
            for who in ai.get("same_floor_as") or []:
                n.near |= self.find_bookings(str(who), exclude=b["id"])
            n.why.append("AI: " + str(ai.get("summary", ""))[:80])
            return n
        # ---- rules fallback
        if C_FLOOR1.search(text) and not C_NOT_LOW.search(text):
            n.floors = {1}
            n.why.append("comment: needs floor 1")
        if C_FAMILY.search(text):
            n.strong_size = 3
        elif C_DOUBLE.search(text):
            n.strong_size = 2
        if C_BIGGER.search(text):
            n.strong_size = max(n.strong_size, min(3, n.min_size + 1))
            n.why.append("comment: needs a bigger room than booked")
        above = re.search(r"(?:nothing|not|no higher|no room) above (?:the )?(first|1st|ground|second|2nd|third|3rd)", text, re.I)
        if not n.floors and (above or C_NOT_HIGH.search(text)):
            lim = {"first": 1, "1st": 1, "ground": 1, "second": 2, "2nd": 2, "third": 3, "3rd": 3}.get(
                (above.group(1).lower() if above else "second"), 2)
            n.strong_floors = set(range(1, lim + 1))
            n.why.append(f"comment: floor {lim} or lower")
        elif not n.floors:
            if C_TOP.search(text):
                n.strong_floors = {4}
            elif C_NOT_LOW.search(text):
                n.strong_floors = {2, 3, 4}
            elif C_HIGH.search(text):
                n.strong_floors = {3, 4}
            else:
                m = C_FLOOR_N.search(text)
                if m:
                    f = int(m.group(1) or m.group(2))
                    tail = text[m.end():m.end() + 25].lower()
                    if re.search(r"or (higher|above|up|more)|and (higher|above|up)|\+", tail):
                        n.strong_floors = set(range(f, 5))
                    elif re.search(r"or (lower|below|down|less)|and (lower|below)", tail):
                        n.strong_floors = set(range(1, f + 1))
                    else:
                        n.strong_floors = {f}
            if C_QUIET.search(text):
                n.prefer_floors |= {3, 4}
        for m in ROOM_RX.finditer(text):
            n.prefer_rooms.add(m.group(1))
        for other in self.bookings.values():
            if other["id"] == b["id"]:
                continue
            surname = str(other.get("guest", "")).split()[-1:] if other.get("guest") else []
            if other["id"] in text or (surname and len(surname[0]) > 2 and
                                       re.search(r"\b" + re.escape(surname[0]) + r"\b", text, re.I)):
                n.near.add(other["id"])
        return n

    def find_bookings(self, who: str, exclude: str) -> set:
        out = set()
        for o in self.bookings.values():
            if o["id"] == exclude:
                continue
            g = str(o.get("guest", ""))
            if o["id"] == who or (g and (g.lower() in who.lower() or who.lower() in g.lower())):
                out.add(o["id"])
        return out

    def hard_ok(self, room: dict, n: Need) -> bool:
        return room["size"] >= n.min_size and (not n.floors or room["floor"] in n.floors)

    def strong_misses(self, room: dict, n: Need) -> int:
        miss = 0
        if n.strong_size and room["size"] < n.strong_size:
            miss += 1
        if n.strong_floors and room["floor"] not in n.strong_floors:
            miss += 1
        return miss

    def is_blocked(self, room: dict) -> bool:
        return room["id"] in self.blocked or room["floor"] in self.blocked_floors

    def room_free_for(self, room: dict, bid: str) -> bool:
        holder = room["occupied_by"] or self.claimed.get(room["id"])
        return holder in (None, bid)

    def available(self, room: dict, bid: str) -> bool:
        return (room["clean"] and not room["cleaner_inside"] and self.room_free_for(room, bid)
                and room["id"] not in self.blocked and room["floor"] not in self.blocked_floors)

    def upcoming(self, minutes: int = 180) -> list:
        out = []
        for b in self.bookings.values():
            if b["state"] == "arrived" or (b["state"] == "booked" and not b.get("room") and b.get("arrival") is not None
                                           and b["arrival"] <= self.now + minutes):
                out.append(b)
        return out

    def score(self, room: dict, b: dict, n: Need, demand: dict) -> float:
        s = 100.0 * self.strong_misses(room, n)
        want = max(n.min_size, n.strong_size, n.soft_size)
        if n.unknown_type:
            s += 30 * (3 - room["size"])  # unknown booking: too small fails, too big is allowed
        else:
            s += 6 * max(0, room["size"] - want)
        if n.soft_size and room["size"] < n.soft_size:
            s += 4
        if n.prefer_floors and room["floor"] not in n.prefer_floors:
            s += 5
        if room["floor"] in n.avoid_floors:
            s += 5
        if n.prefer_rooms and room["id"] not in n.prefer_rooms:
            s += 8
        if n.near:
            floors = {self.bookings[x]["room"][0] for x in n.near
                      if x in self.bookings and self.bookings[x].get("room")}
            if floors and str(room["floor"]) not in floors:
                s += 12
        if room["floor"] == 1 and not n.floors:
            s += 7 + (40 if demand["step_free"] >= demand["floor1_free"] else 0)
        if room["size"] == 3 and want < 3:
            s += 40 if demand["family"] >= demand["family_free"] else 0
        if room["id"] in self.broken:
            s += 60
        return s

    def demand(self, exclude: str) -> dict:
        """Scarce rooms: step-free (floor 1) and family. Count the rest of today's need for them
        against the ones not yet taken, so they aren't given away to guests who don't need them."""
        later = [b for b in self.bookings.values() if b["id"] != exclude and (
            b["state"] == "arrived" or (b["state"] == "booked" and not b.get("room")))]
        needs = [self.need_for(b) for b in later]
        untaken = [r for r in self.rooms.values() if not r["occupied_by"] and not self.claimed.get(r["id"])
                   and not self.is_blocked(r)]
        return {"step_free": sum(1 for n in needs if n.floors == {1}),
                "floor1_free": sum(1 for r in untaken if r["floor"] == 1),
                "family": sum(1 for n in needs if max(n.min_size, n.strong_size) == 3),
                "family_free": sum(1 for r in untaken if r["size"] == 3)}

    def best_room(self, b: dict, exclude_rooms=()) -> tuple:
        n = self.need_for(b)
        d = self.demand(b["id"])
        cands = [r for r in self.rooms.values() if self.available(r, b["id"]) and self.hard_ok(r, n)
                 and r["id"] not in exclude_rooms]
        if not cands:
            return None, n, None
        cands.sort(key=lambda r: (self.score(r, b, n, d), r["id"]))
        return cands[0], n, self.score(cands[0], b, n, d)

    def better_coming(self, b: dict, n: Need) -> bool:
        """Is a room that meets the comment being cleaned right now?"""
        for r in self.rooms.values():
            if (r["id"] in self.clean_pending or r["cleaner_inside"]) and self.hard_ok(r, n) \
                    and self.strong_misses(r, n) == 0 and self.room_free_for(r, b["id"]) \
                    and r["id"] not in self.blocked and r["floor"] not in self.blocked_floors:
                return True
        return False

    # ---------------------------------------------------------------- actions
    def assign(self, b: dict, room: dict, why: str) -> bool:
        ok, p = self.api.call("POST", "/assign", {"booking_id": b["raw_id"], "room": room["raw"]})
        if not ok:
            self.log(f"Assign {b['id']} -> {room['id']} failed: {p}", "WARN")
            self.assign_retry_at[b["id"]] = time.monotonic() + 3
            if b["state"] == "booked" and 400 <= (p.get("_status") or 0) < 500 and p.get("_status") != 429:
                self.preassign_refused += 1
                if self.preassign_refused >= 2 and self.args.preassign > 0:
                    self.args.preassign = 0
                    self.log("The system refuses rooms before arrival - switching to assigning on arrival only.", "ALERT")
            return False
        old = b.get("room")
        if old and self.claimed.get(old) == b["id"]:
            self.claimed.pop(old, None)
            if old in self.rooms:
                self.rooms[old]["occupied_by"] = None
                if b["state"] == "staying":
                    self.rooms[old]["clean"] = False
                    self.dirty_since.setdefault(old, self.now)
        b["room"] = room["id"]
        self.claimed[room["id"]] = b["id"]
        if b["state"] == "arrived":
            room["occupied_by"] = b["id"]
            b["state"] = "staying"
        self.log(f"ASSIGN {b['id']} ({b.get('guest', '?')}) -> room {room['id']} "
                 f"[{room['type']}, floor {room['floor']}] - {why}")
        return True

    def recheck_rooms(self) -> None:
        """After a booking change: does the room we gave still suit the guest? If not, fix it now."""
        for b in self.bookings.values():
            if not b.get("recheck"):
                continue
            room = self.rooms.get(b.get("room") or "")
            if b["state"] not in ("booked", "staying") or not room:
                b["recheck"] = False
                continue
            if self.assign_retry_at.get(b["id"], 0) > time.monotonic():
                continue
            n = self.need_for(b)
            hard_bad = not self.hard_ok(room, n)
            comment_bad = self.strong_misses(room, n) > 0
            if not hard_bad and not comment_bad:
                b["recheck"] = False
                continue
            new, n2, sc = self.best_room(b, exclude_rooms={room["id"]})
            if new and (hard_bad or sc < 100):
                why = "no longer meets their needs" if hard_bad else "doesn't match their new request"
                if self.assign(b, new, f"booking changed - room {room['id']} {why}; needs {n.describe()}"):
                    if b["state"] == "staying":
                        self.stats["moved"] += 1
                    b["recheck"] = False
            elif not b.get("recheck_warned"):
                b["recheck_warned"] = True
                self.log(f"{b['id']}'s room {room['id']} no longer suits them ({n.describe()}) and no better room "
                         f"is free yet - will keep trying.", "ALERT")

    def assign_rooms(self) -> None:
        self.recheck_rooms()
        now_real = time.monotonic()
        # 1) guests standing at the desk, longest waiting first
        waiting = sorted((b for b in self.bookings.values() if b["state"] == "arrived" and not b.get("room")),
                         key=lambda b: b.get("arrived_at") or 0)
        for b in waiting:
            if self.assign_retry_at.get(b["id"], 0) > now_real:
                continue
            room, n, sc = self.best_room(b)
            waited = self.now - (b.get("arrived_at") or self.now)
            if not room:
                if waited >= 10 and not b.get("warned"):
                    b["warned"] = True
                    self.log(f"NO SUITABLE ROOM for arrived guest {b['id']} ({n.describe()}) - waited {waited} min. "
                             f"Rushing cleaning.", "ALERT")
                continue
            if sc >= 100 and waited < GUEST_WAIT_MIN - 8 and self.better_coming(b, n):
                continue  # a room that matches their comment is being cleaned - hold a little
            note = "arrived guest" + (" (doesn't fully match comment - best available)" if sc >= 100 else "")
            if self.assign(b, room, f"{note}; needs {n.describe()}"):
                self.stats["assigned"] += 1
        # 2) pre-assign shortly before arrival so the room is ready when they walk in
        if self.args.preassign <= 0:
            return
        soon = sorted((b for b in self.bookings.values() if b["state"] == "booked" and not b.get("room")
                       and b.get("arrival") is not None and b["arrival"] - self.now <= self.args.preassign),
                      key=lambda b: b["arrival"])
        for b in soon:
            if self.assign_retry_at.get(b["id"], 0) > now_real:
                continue
            room, n, sc = self.best_room(b)
            if room and sc < 100:
                if self.assign(b, room, f"pre-assigned for {hhmm(b['arrival'])} arrival; needs {n.describe()}"):
                    self.stats["preassigned"] += 1
            elif room is None:
                pass  # cleaning priority will pick this up

    def dispatch_cleaning(self) -> None:
        now_real = time.monotonic()
        for r, t in list(self.clean_pending.items()):
            if now_real - t > 120 and not self.rooms.get(r, {}).get("cleaner_inside"):
                self.clean_pending.pop(r, None)  # lost track - let the rooms list decide again
        busy = {r["id"] for r in self.rooms.values() if r["cleaner_inside"]} | set(self.clean_pending)
        free = self.cleaners - len(busy)
        if free <= 0:
            return
        dirty = [r for r in self.rooms.values()
                 if not r["clean"] and not r["occupied_by"] and not r["cleaner_inside"]
                 and r["id"] not in busy and (self.clean_blocked or not self.is_blocked(r))
                 and self.clean_retry_at.get(r["id"], 0) <= now_real
                 and not (self.claimed.get(r["id"]) and self.bookings.get(self.claimed[r["id"]], {}).get("state") == "staying")]
        if not dirty:
            return
        # rooms someone is (or will soon be) waiting for go first
        urgent_needs = []
        for b in self.upcoming(150):
            if b.get("room") and b["state"] != "arrived":
                continue
            room, n, sc = self.best_room(b)
            if room is None or sc >= 100:
                eta = b.get("arrived_at") if b["state"] == "arrived" else b.get("arrival", self.now)
                urgent_needs.append((eta or self.now, n))
        if self.evacuate:
            for b in self.guests_in_blocked():
                urgent_needs.append((self.now - 60, self.need_for(b)))
        for b in self.bookings.values():  # a change made their room wrong and nothing better is free
            if b.get("recheck") and b.get("recheck_warned"):
                urgent_needs.append((self.now - 30, self.need_for(b)))
        urgent_needs.sort(key=lambda x: x[0])

        def prio(r):
            if r["id"] in self.notice_clean:
                return (-1, 0, r["id"])  # the notice says it must be clean by the deadline
            if self.is_blocked(r):
                return (2, 0, r["id"])  # closed rooms: still cleaned (4-hour rule), but last
            for i, (eta, n) in enumerate(urgent_needs):
                if self.hard_ok(r, n):
                    return (0, i, -r["size"] if n.min_size >= 3 else r["size"])
            age = self.now - self.dirty_since.get(r["id"], self.now)
            return (1, -age, r["id"])
        dirty.sort(key=prio)
        for r in dirty[:free]:
            ok, p = self.api.call("POST", "/clean", {"room": r["raw"]})
            if ok:
                self.clean_pending[r["id"]] = now_real
                self.stats["cleans"] += 1
                age = self.now - self.dirty_since.get(r["id"], self.now)
                self.log(f"CLEAN room {r['id']} (dirty {age} min{', needed for a guest' if prio(r)[0] == 0 else ''})")
            else:
                self.clean_retry_at[r["id"]] = now_real + 5
                self.log(f"Clean {r['id']} refused: {p}", "WARN")

    def dispatch_repairs(self) -> None:
        if self.repair_busy_since is not None and self.now - self.repair_busy_since > REPAIR_MIN + 30:
            self.log(f"No repair.finished seen for {self.repair_room} - assuming the repair person is free.", "WARN")
            self.repair_busy_since = None
        if self.repair_busy_since is not None or not self.repair_q or not self.repair_available \
                or getattr(self, "repair_retry_at", 0) > time.monotonic():
            return
        self.repair_q.sort(key=lambda j: (0 if j["safety"] else 1, j["deadline"]))
        job = self.repair_q[0]
        ok, p = self.api.call("POST", "/repair", {"room": self.rooms.get(job["room"], {}).get("raw", job["room"])})
        if ok:
            self.repair_q.pop(0)
            self.repair_busy_since = self.now
            self.repair_room = job["room"]
            self.stats["repairs"] += 1
            self.log(f"REPAIR sent to room {job['room']} ({job['why']}; due by {hhmm(job['deadline'])})")
        else:
            job["fails"] = job.get("fails", 0) + 1
            self.log(f"Repair for {job['room']} refused: {p}", "WARN")
            if job["fails"] >= 5:
                self.repair_q.pop(0)
                self.log(f"Giving up on repair for {job['room']} - use `repair {job['room']}` by hand.", "ALERT")
            else:
                self.repair_retry_at = time.monotonic() + 4

    def queue_repair(self, room: str, why: str, safety: bool, reported: int) -> None:
        if not room or any(j["room"] == room for j in self.repair_q) or room == self.repair_room and self.repair_busy_since is not None:
            return
        self.broken.add(room)
        self.repair_q.append({"room": room, "why": why, "safety": safety,
                              "deadline": reported + (30 if safety else 120)})

    # ---------------------------------------------------------------- guest messages
    def on_message(self, ev: dict, data: dict) -> None:
        mid = str(data.get("message_id"))
        if mid in self.messages:
            return
        text = str(data.get("text", ""))
        bid = str(data.get("booking_id")) if data.get("booking_id") is not None else None
        rules = rule_message(text)
        urgent = "safety" in rules["topics"]
        b = self.bookings.get(bid) if bid else None
        m = {"id": mid, "raw_id": data.get("message_id"), "booking": bid, "text": text,
             "at": parse_time(ev.get("occurred_at")) or self.now, "rules": rules,
             "received_real": time.monotonic(), "done": False, "tries": 0}
        if self.brain.on:
            info = f"Guest booking: {json.dumps({k: b.get(k) for k in ('guest', 'room', 'room_type', 'state')}) if b else 'unknown'}"
            m["ai"] = self.brain.submit(self.brain.ask_json, MESSAGE_PROMPT, f"{info}\nMessage: {text}")
        self.messages[mid] = m
        self.log(f"MESSAGE {mid} from {bid} ({b.get('guest', '?') if b else '?'}): \"{text}\""
                 + ("  <-- SAFETY" if urgent else ""))

    def answer_messages(self) -> None:
        now_real = time.monotonic()
        todo = [m for m in self.messages.values() if not m["done"] and m.get("retry_at", 0) <= now_real]
        todo.sort(key=lambda m: (0 if "safety" in m["rules"]["topics"] else 1, m["at"]))
        for m in todo:
            ai_fut = m.get("ai")
            res = None
            if ai_fut is not None:
                if not ai_fut.done() and now_real - m["received_real"] < self.args.ai_wait:
                    continue
                res = ai_fut.result() if ai_fut.done() else None
            self.reply(m, res)

    def reply(self, m: dict, ai: dict | None) -> None:
        r = m["rules"]
        if ai and isinstance(ai.get("topics"), list):
            topics = [t for t in ai["topics"] if t in TOPICS]
            # rules are the safety net for the two topics that drive escalation
            for t in ("safety", "refund"):
                if t in r["topics"] and t not in topics:
                    topics.append(t)
            topics = topics or r["topics"]
            info = {**r, **{k: ai.get(k) for k in ("repair_needed", "repair_room", "wants_room_move") if k in ai}}
            answer = str(ai.get("answer_to_question") or "")
        else:
            topics, info, answer = r["topics"], r, ""
        topics = [t for t in TOPICS if t in topics]  # stable order, no duplicates
        escalate = "refund" in topics or "safety" in topics
        b = self.bookings.get(m["booking"]) if m["booking"] else None
        guest_room = b.get("room") if b else None
        actions = []
        # repairs
        if info.get("repair_needed") or "room_problem" in topics:
            room = str(info.get("repair_room") or guest_room or "")
            if room and room in self.rooms:
                self.queue_repair(room, f"message {m['id']}: {m['text'][:50]}", "safety" in topics, m["at"])
                actions.append("repair")
        # moves - only with a good reason: the guest asks and something is wrong, or it is unsafe to stay
        if b and b["state"] == "staying" and guest_room and (
                (info.get("wants_room_move") and set(topics) & {"room_problem", "noise", "safety"})):
            new, n, sc = self.best_room(b, exclude_rooms={guest_room})
            if new and sc < 100 and self.assign(b, new, f"guest asked to move ({', '.join(topics)})"):
                self.stats["moved"] += 1
                actions.append(f"moved:{new['id']}")
        if b and "late_arrival" in topics:
            b["late"] = True
        if b and "early_checkin" in topics and b["state"] == "booked":
            b["early"] = True
            b["arrival"] = min(b.get("arrival") or self.now, self.now + 30)
        text = self.compose(topics, actions, answer, b)
        ok, p = self.api.call("POST", "/reply", {"message_id": m["raw_id"], "text": text,
                                                 "topics": topics, "escalate": escalate})
        late = self.now - m["at"]
        if ok or (p.get("_status") in (400, 409) and re.search(r"already", json.dumps(p), re.I)):
            m["done"] = True
            self.stats["replies"] += 1
            self.stats["escalated"] += int(escalate)
            self.log(f"REPLY {m['id']} after {late} min topics={topics} escalate={escalate}: {text}")
        else:
            m["tries"] += 1
            m["retry_at"] = time.monotonic() + 3
            self.log(f"Reply to {m['id']} failed ({p}); will retry.", "WARN")
            if m["tries"] >= 6:
                m["done"] = True
                self.log(f"Gave up replying to {m['id']} - reply by hand with the `reply` command.", "ALERT")

    @staticmethod
    def compose(topics: list, actions: list, answer: str, b: dict | None) -> str:
        name = ""
        if b and b.get("guest"):
            name = " " + str(b["guest"]).split()[0]
        parts = [f"Hello{name}, thank you for your message."]
        if "safety" in topics:
            parts.append("Your safety comes first: we have alerted the duty manager and staff are coming to you now. "
                         "If anyone is in immediate danger, please leave the area and call the emergency services.")
        moved = [a.split(":")[1] for a in actions if a.startswith("moved:")]
        if moved:
            parts.append(f"We have moved you to room {moved[0]}; please collect your new key at reception.")
        if "room_problem" in topics:
            parts.append("We're sorry something in your room isn't right. "
                         + ("Our repair technician has been booked and will come to fix it as soon as possible."
                            if "repair" in actions else "Our team will look into it straight away."))
        if "noise" in topics:
            parts.append("We're sorry about the noise - our staff will deal with it right away.")
        if "late_arrival" in topics:
            parts.append("Thanks for letting us know you'll be late. Your booking is safe and your room "
                         "will be ready when you arrive.")
        if "early_checkin" in topics:
            parts.append("We'll do our best to have your room ready early and will let you know as soon as it is.")
        if "lost_property" in topics:
            parts.append("We've asked housekeeping and our lost-property team to look for it and will "
                         "contact you as soon as we know more.")
        if "refund" in topics:
            parts.append("I've passed your request to our manager, who is the only person who can decide "
                         "about money back. They will contact you directly.")
        if "question" in topics:
            safe = answer and not re.search(r"refund|money|compensat|reimburs|discount|free|guarantee|promise|"
                                            r"upgrade|\b\d{1,2}(:\d\d)?\s*(am|pm)\b", answer, re.I)
            parts.append(answer.strip() if safe else
                         "Our front desk team will get back to you with the details shortly.")
        parts.append("Kind regards, the front desk team")
        return " ".join(parts)

    # ---------------------------------------------------------------- the notice
    def on_notice(self, ev: dict, text: str) -> None:
        bar = "!" * 78
        self.log(bar, "NOTICE")
        self.log(f"NOTICE: {text}", "NOTICE")
        self.log(bar, "NOTICE")
        print("\a", end="", flush=True)
        n = {"text": text, "at": parse_time(ev.get("occurred_at")) or self.now, "deadline": None, "applied": False}
        m = re.search(r"(?:by|before|at|deadline[: ]*|deadline is|no later than|from)\s*(\d{1,2}[:.]\d{2})", text, re.I)
        if m:
            n["deadline"] = parse_time(m.group(1))
        else:
            m = re.search(r"within (\d+)\s*(hotel )?(minutes?|mins?|hours?)", text, re.I)
            if m:
                k = int(m.group(1)) * (60 if m.group(3).lower().startswith("h") else 1)
                n["deadline"] = n["at"] + k
        n["rules"] = self.rule_notice(text)
        if self.brain.on:
            n["ai"] = self.brain.submit(self.brain.ask_json, NOTICE_PROMPT, f"Hotel time {hhmm(self.now)}. Notice: {text}", 700)
        self.notices.append(n)
        self.log(f"Notice deadline: {hhmm(n['deadline'])}. Rules read it as: {n['rules']}", "NOTICE")

    def rule_notice(self, text: str) -> dict:
        """Read a notice without AI. Rooms or floors it names are closed to new guests, guests in
        them are moved, and if it says 'clean' they are cleaned first."""
        d: dict = {"block_rooms": [], "block_floors": [], "move_guests_out": False, "clean_rooms": []}
        rooms = sorted(set(ROOM_RX.findall(text)))
        floors = sorted({int(a or b) for a, b in C_FLOOR_N.findall(text)})
        words = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "an": 1, "a": 1, "half an": 0.5}
        give = rx(r"\b(give|assign|put|reserve|hold|keep)\b.{0,40}\b(for|to)\b.{0,30}\b(vip|guest|booking|b\d+)")
        close = rx(r"(empty|vacat|clear|inspect|closed|close|out of (service|order|use)|leak|flood|burst|fire|"
                   r"evacuat|unavailable|shut|no power|power cut|outage|do not (use|assign|give|let|put)|"
                   r"don'?t (use|assign|give|put)|can'?t be used|cannot be used|must not|unsafe|gas|smoke|"
                   r"asbestos|pest|infest|contaminat|blocked|be moved|must move|need to move|needs? to be moved|"
                   r"no guests?|without guests|nobody|no one)")
        if give.search(text) and not close.search(text):
            m = re.search(r"\b(B[-_]?\d+)\b", text, re.I)
            if m and rooms:
                d["assign"] = [{"booking_id": m.group(1), "room": rooms[0]}]
            d["manual_steps"] = "Notice asks to give a room to someone - check with `bookings` and use `assign`."
        elif close.search(text) or rx(r"\bmove|relocat|transfer").search(text):
            d["block_rooms"], d["block_floors"] = rooms, floors
            d["move_guests_out"] = True
        if rx(r"\bclean").search(text) and (rooms or floors):
            d["clean_rooms"] = rooms + [r for r in self.rooms if self.rooms[r]["floor"] in floors]
        m = re.search(r"for (?:the next )?(\d+|one|two|three|four|five|six|an|a|half an)\s*(hours?|minutes?|mins?)", text, re.I)
        if m:
            k = m.group(1).lower()
            n = float(k) if k.isdigit() else words.get(k, 1)
            d["block_minutes"] = int(n * (60 if m.group(2).lower().startswith("h") else 1))
        if rx(r"rest of the day|until (the )?end of (the )?day|all day").search(text):
            d["block_minutes"] = None
        if rx(r"(both|all|no|two|2) cleaners?.*(sick|ill|off|absent|unavailable|home|strike)|no cleaners").search(text):
            d["cleaners"] = 0
        elif rx(r"cleaner.*(sick|ill|off|absent|unavailable|went home|left|strike|leaves)|only (one|1) cleaner").search(text):
            d["cleaners"] = 1
        if rx(r"repair\w*\s*(person|man|woman|technician|staff)?.*(sick|ill|off|unavailable|gone|away|left|busy)").search(text):
            d["repair_available"] = False
        m = re.search(r"(\d+(?:\.\d+)?)\s*requests?\s*(a|per|/)\s*second", text, re.I)
        if m:
            d["max_requests_per_second"] = float(m.group(1))
        return d

    def apply_notice(self, n: dict, d: dict, source: str) -> None:
        self.log(f"Applying notice actions ({source}): {d}", "NOTICE")
        for r in d.get("block_rooms") or []:
            if str(r) in self.rooms or ROOM_RX.fullmatch(str(r)):
                self.blocked.add(str(r))
        for f in d.get("block_floors") or []:
            try:
                self.blocked_floors.add(int(f))
            except (TypeError, ValueError):
                pass
        if d.get("move_guests_out") and (self.blocked or self.blocked_floors):
            self.evacuate = True
        if d.get("cleaners") is not None:
            self.cleaners = max(0, int(d["cleaners"]))
            self.log(f"Cleaners available now: {self.cleaners}", "NOTICE")
        if d.get("repair_available") is not None:
            self.repair_available = bool(d["repair_available"])
        if d.get("max_requests_per_second"):
            rps = max(0.3, float(d["max_requests_per_second"]) * 0.8)
            self.api.set_rps(rps)
            self.log(f"API rate set to {rps:.2f} requests/second", "NOTICE")
        for a in d.get("assign") or []:
            b = self.bookings.get(str(a.get("booking_id")))
            room = self.rooms.get(str(a.get("room")))
            if b and room:
                self.assign(b, room, "required by notice")
        for r in d.get("clean_rooms") or []:
            if str(r) in self.rooms:
                self.clean_retry_at.pop(str(r), None)
                self.notice_clean.add(str(r))  # cleaned before anything else
        if d.get("block_minutes") and n.get("deadline") is not None:
            until = n["deadline"] + int(d["block_minutes"])
            for r in d.get("block_rooms") or []:
                self.block_until[str(r)] = until
            for f in d.get("block_floors") or []:
                self.block_until[f"floor{int(f)}"] = until
            self.log(f"Rooms reopen at {hhmm(until)}.", "NOTICE")
        for r in d.get("repair_rooms") or []:
            self.queue_repair(str(r), "required by notice", True, self.now - 90)
        if d.get("manual_steps"):
            self.log(f"MANUAL STEPS SUGGESTED: {d['manual_steps']}", "NOTICE")
        self.log(f"Blocked rooms {sorted(self.blocked)} floors {sorted(self.blocked_floors)}; "
                 f"evacuate={self.evacuate}. Change with console commands if this is wrong.", "NOTICE")

    def handle_notices(self) -> None:
        now_real = time.monotonic()
        for n in self.notices:
            if n["applied"]:
                continue
            fut = n.get("ai")
            if fut is not None and not fut.done() and now_real - n.setdefault("real", now_real) < 10:
                continue
            ai = fut.result() if fut is not None and fut.done() else None
            n["applied"] = True
            if ai:
                if ai.get("deadline") and not n["deadline"]:
                    n["deadline"] = parse_time(ai["deadline"])
                # union with the rules so nothing obvious is missed
                merged = dict(ai)
                for k in ("block_rooms", "block_floors"):
                    merged[k] = sorted(set(map(str if k == "block_rooms" else int, ai.get(k) or [])) |
                                       set(n["rules"].get(k) or []))
                merged["move_guests_out"] = bool(ai.get("move_guests_out") or n["rules"].get("move_guests_out"))
                merged["clean_rooms"] = sorted(set(map(str, ai.get("clean_rooms") or [])) | set(n["rules"].get("clean_rooms") or []))
                if "block_minutes" in n["rules"]:
                    merged["block_minutes"] = n["rules"]["block_minutes"]
                self.apply_notice(n, merged, "AI + rules")
            else:
                self.apply_notice(n, n["rules"], "rules")
        for key, until in list(self.block_until.items()):
            if self.now >= until:
                del self.block_until[key]
                if key.startswith("floor"):
                    self.blocked_floors.discard(int(key[5:]))
                else:
                    self.blocked.discard(key)
                self.notice_clean.discard(key)
                self.log(f"Notice window over - {key} is open for guests again.", "NOTICE")
        if self.evacuate:
            self.move_out_of_blocked()
        for n in self.notices:
            if n.get("deadline") is not None and not n.get("checked") and self.now >= n["deadline"]:
                n["checked"] = True
                bad = [r for r in self.rooms.values() if self.is_blocked(r) and
                       (r["occupied_by"] or (r["id"] in self.notice_clean and not r["clean"]))]
                self.log("Notice deadline reached: " + ("all rooms ready." if not bad else
                         f"NOT ready: {[r['id'] for r in bad]}"), "NOTICE" if not bad else "ALERT")

    def guests_in_blocked(self) -> list:
        out = []
        for b in self.bookings.values():
            r = b.get("room")
            if b["state"] in ("staying", "booked") and r and (r in self.blocked or (r in self.rooms and self.rooms[r]["floor"] in self.blocked_floors)):
                out.append(b)
        return out

    def move_out_of_blocked(self) -> None:
        for b in self.guests_in_blocked():
            if self.assign_retry_at.get(b["id"], 0) > time.monotonic():
                continue
            new, n, sc = self.best_room(b)
            if new is None:
                if not b.get("evac_warned"):
                    b["evac_warned"] = True
                    self.log(f"Cannot move {b['id']} out of {b['room']} yet - no suitable clean room "
                             f"({n.describe()}). Cleaning is prioritised for it.", "ALERT")
                continue
            if self.assign(b, new, f"moved because of the notice (was in {b['room']})"):
                self.stats["moved"] += 1

    # ---------------------------------------------------------------- events
    def poll_events(self) -> None:
        for _ in range(10):  # drain up to 500 events per tick
            ok, p = self.api.call("GET", f"/events?after={self.after}")
            if not ok:
                return
            events = first_list(p, "events")
            for ev in events:
                self.handle_event(ev)
            nxt = p.get("next") if isinstance(p, dict) else None
            if nxt is None and events:
                nxt = max(int(e.get("event_id", 0)) for e in events)
            if nxt is not None:
                self.after = nxt
            if len(events) < 50:
                return

    def handle_event(self, ev: dict) -> None:
        eid = ev.get("event_id")
        if eid is not None:
            if eid in self.seen_events:
                return  # the old system sometimes repeats events
            self.seen_events.add(eid)
        typ = ev.get("type", "")
        data = ev.get("data") or {}
        if not isinstance(data, dict):
            data = {"value": data}
        at = parse_time(ev.get("occurred_at")) or self.now
        bid = str(data.get("booking_id")) if data.get("booking_id") is not None else None
        if typ == "booking.created":
            raw = data.get("booking") if isinstance(data.get("booking"), dict) else data
            self.merge_booking(raw)
        elif typ == "booking.changed":
            changes = extract_changes(data)
            self.log(f"Booking {bid} changed: {changes}   (raw: {json.dumps(data, default=str)[:300]})")
            b = self.merge_booking({"booking_id": data.get("booking_id"), **changes})
            if b:
                b["recheck"] = True  # assign_rooms() checks the room still suits them
        elif typ == "booking.cancelled":
            b = self.bookings.get(bid) or self.merge_booking({"booking_id": data.get("booking_id")})
            b["state"] = "cancelled"
            b["event_fields"].add("status")
            if b.get("room") and self.claimed.get(b["room"]) == bid:
                self.claimed.pop(b["room"], None)
            self.log(f"Booking {bid} cancelled.")
        elif typ == "guest.arrived":
            b = self.bookings.get(bid)
            if b is None:
                self.refresh_bookings()
                b = self.bookings.get(bid) or self.merge_booking({"booking_id": data.get("booking_id")})
            b["arrived_at"] = at
            b["event_fields"].add("status")
            if b.get("room") and self.claimed.get(b["room"]) == bid:
                b["state"] = "staying"
                self.log(f"ARRIVED {bid} ({b.get('guest', '?')}) - room {b['room']} already assigned.")
            else:
                b["state"] = "arrived"
                b["room"] = None
                self.log(f"ARRIVED {bid} ({b.get('guest', '?')}) - needs a room now.")
        elif typ == "guest.checked_out":
            b = self.bookings.get(bid)
            if b and b["state"] == "checked_out":
                return  # already handled
            room = str(data.get("room") or (b or {}).get("room") or "")
            if b:
                b["state"] = "checked_out"
                b["event_fields"].add("status")
            if room:
                self.claimed.pop(room, None)
                self.dirty_since[room] = at
                if room in self.rooms:
                    self.rooms[room].update(occupied_by=None, clean=False)
            self.log(f"CHECKED OUT {bid} from room {room}.")
        elif typ == "message.received":
            self.on_message(ev, data)
        elif typ == "cleaning.finished":
            room = str(data.get("room"))
            self.clean_pending.pop(room, None)
            self.dirty_since.pop(room, None)
            if room in self.rooms:
                self.rooms[room].update(clean=True, cleaner_inside=False)
            self.log(f"Cleaning finished in {room}.")
        elif typ == "repair.finished":
            room = str(data.get("room"))
            self.broken.discard(room)
            if self.repair_room == room:
                self.repair_busy_since, self.repair_room = None, None
            self.log(f"Repair finished in {room}.")
        elif typ == "notice":
            self.on_notice(ev, str(data.get("text", data.get("value", json.dumps(data)))))
        else:
            self.log(f"Unknown event type {typ}: {data}", "WARN")

    # ---------------------------------------------------------------- status & dashboard
    def check_status(self) -> None:
        ok, p = self.api.call("GET", "/status")
        self.last_status = time.monotonic()
        if not ok or not isinstance(p, dict):
            return
        flat = json.dumps(p).lower()
        if p.get("finished") is True or p.get("day_finished") is True or p.get("done") is True or \
                re.search(r'"(status|state)": "(finished|ended|over|done|complete|completed)"', flat):
            self.finished = True
            self.log(f"Day finished: {p}")

    def dashboard(self, force: bool = False) -> None:
        hour = self.now // 60
        if not force and hour == self.last_dash_hour:
            return
        self.last_dash_hour = hour
        rs = list(self.rooms.values())
        occ = sum(1 for r in rs if r["occupied_by"])
        dirty = sum(1 for r in rs if not r["clean"] and not r["occupied_by"])
        ready = sum(1 for r in rs if self.available(r, ""))
        waiting = sum(1 for b in self.bookings.values() if b["state"] == "arrived")
        open_msgs = sum(1 for m in self.messages.values() if not m["done"])
        self.log(f"DASHBOARD occupied {occ}/{len(rs)} | ready {ready} | dirty {dirty} | cleaning "
                 f"{len(self.clean_pending)} | guests waiting {waiting} | open messages {open_msgs} | "
                 f"repairs queued {len(self.repair_q)} | stats {self.stats} | api calls {self.api.calls}, errors {self.api.errors}")

    # ---------------------------------------------------------------- console
    def console_reader(self) -> None:
        for line in sys.stdin:
            self.console.put(line.strip())

    def run_console(self) -> None:
        while not self.console.empty():
            line = self.console.get()
            if not line:
                continue
            try:
                self.command(line)
            except Exception as e:
                self.log(f"Command failed: {e!r}", "WARN")

    def command(self, line: str) -> None:
        parts = line.split()
        cmd, a = parts[0].lower(), parts[1:]
        if cmd == "help":
            print(CONSOLE_HELP, flush=True)
        elif cmd == "status":
            self.dashboard(force=True)
            for n in self.notices:
                self.log(f"Notice (deadline {hhmm(n['deadline'])}): {n['text']}")
        elif cmd == "rooms":
            self.refresh_rooms()
            for r in sorted(self.rooms.values(), key=lambda r: r["id"]):
                flags = ("BLOCKED " if r["id"] in self.blocked or r["floor"] in self.blocked_floors else "") + \
                        ("BROKEN " if r["id"] in self.broken else "")
                print(f"  {r['id']} f{r['floor']} {r['type']:<6} occ={r['occupied_by'] or '-':<8} "
                      f"clean={r['clean']!s:<5} cleaner={r['cleaner_inside']!s:<5} claimed={self.claimed.get(r['id'], '-')} {flags}", flush=True)
        elif cmd == "bookings":
            for b in sorted(self.bookings.values(), key=lambda b: (b.get("arrival") or 0)):
                if b["state"] in ("cancelled", "checked_out") and "all" not in a:
                    continue
                print(f"  {b['id']:<8} {str(b.get('guest', '')):<22} {b['room_type']:<6} {b['state']:<10} "
                      f"room={b.get('room') or '-':<4} arr={hhmm(b.get('arrival'))} need: {self.need_for(b).describe()}"
                      + (f' | "{b["comment"]}"' if b.get("comment") else ""), flush=True)
        elif cmd == "msgs":
            for m in self.messages.values():
                print(f"  {m['id']} {'done' if m['done'] else 'OPEN'} {m['booking']}: {m['text']}", flush=True)
        elif cmd in ("assign", "move"):
            b, room = self.bookings.get(a[0]), self.rooms.get(a[1])
            if b and room:
                self.assign(b, room, "by hand")
            else:
                self.api.call("POST", "/assign", {"booking_id": a[0], "room": a[1]})
        elif cmd == "clean":
            for r in a:
                ok, p = self.api.call("POST", "/clean", {"room": self.rooms.get(r, {}).get("raw", r)})
                self.log(f"clean {r}: {ok} {p}")
                if ok:
                    self.clean_pending[r] = time.monotonic()
        elif cmd == "repair":
            for r in a:
                self.queue_repair(r, "by hand", True, self.now - 200)
        elif cmd == "reply":
            mid, topics, esc, text = a[0], [t for t in a[1].split(",") if t in TOPICS], a[2].lower().startswith("y"), " ".join(a[3:])
            m = self.messages.get(mid)
            ok, p = self.api.call("POST", "/reply", {"message_id": m["raw_id"] if m else mid, "text": text,
                                                     "topics": topics, "escalate": esc})
            if m and ok:
                m["done"] = True
            self.log(f"reply {mid}: {ok} {p}")
        elif cmd == "block":
            self.blocked |= set(a)
        elif cmd == "unblock":
            self.blocked -= set(a)
        elif cmd == "blockfloor":
            self.blocked_floors |= {int(x) for x in a}
        elif cmd == "unblockfloor":
            self.blocked_floors -= {int(x) for x in a}
        elif cmd == "evacuate":
            self.evacuate = not a or a[0] != "off"
        elif cmd == "cleanblocked":
            self.clean_blocked = a[0] == "on"
        elif cmd == "cleaners":
            self.cleaners = int(a[0])
        elif cmd == "repairs":
            self.repair_available = a[0] == "on"
        elif cmd == "rps":
            self.api.set_rps(float(a[0]))
        elif cmd == "header":
            k, v = line.split(None, 1)[1].split(":", 1)
            self.api.extra_headers[k.strip()] = v.strip()
        elif cmd == "base":
            self.api.base = a[0].rstrip("/")
        elif cmd == "call":
            body = json.loads(" ".join(a[2:])) if len(a) > 2 else None
            ok, p = self.api.call(a[0].upper(), a[1], body)
            self.log(f"call {a[0]} {a[1]} -> {ok} {json.dumps(p)[:1500]}")
        elif cmd == "pause":
            self.paused = True
            self.log("Automation PAUSED - events are still read. `resume` to continue.", "ALERT")
        elif cmd == "resume":
            self.paused = False
            self.log("Automation resumed.")
        elif cmd == "quit":
            self.finished = True
        else:
            print("Unknown command - type help", flush=True)

    # ---------------------------------------------------------------- main loop
    def run(self) -> None:
        self.log(f"Hotel autopilot starting. API {self.api.base} | AI {'on (' + self.brain.model + ')' if self.brain.on else 'off (rules only)'} "
                 f"| pre-assign {self.args.preassign} hotel min before arrival. Type `help` for commands.")
        threading.Thread(target=self.console_reader, daemon=True).start()
        while True:
            ok, p = self.api.call("GET", "/status")
            if ok:
                self.log(f"Status: {p}")
                break
            self.log(f"Can't read /status yet ({p}). Is the key right and the day started? Retrying in 5 s.", "WARN")
            time.sleep(5)
        self.refresh_rooms()
        self.refresh_bookings()
        self.poll_events()
        while not self.finished:
            t0 = time.monotonic()
            self.run_console()
            self.poll_events()
            if time.monotonic() - self.last_rooms > self.args.rooms_every:
                self.refresh_rooms()
            if self.now // 60 != self.last_bookings_hour and time.monotonic() - self.last_bookings > 5:
                self.refresh_bookings()
            if time.monotonic() - self.last_status > 10:
                self.check_status()
            if not self.paused:
                self.handle_notices()
                self.answer_messages()
                self.assign_rooms()
                self.dispatch_cleaning()
                self.dispatch_repairs()
                self.check_waiting()
            self.dashboard()
            time.sleep(max(0.0, self.args.tick - (time.monotonic() - t0)))
        self.dashboard(force=True)
        self.save_summary()

    def check_waiting(self) -> None:
        for b in self.bookings.values():
            if b["state"] == "arrived" and b.get("arrived_at") is not None and self.now - b["arrived_at"] > GUEST_WAIT_MIN + 5:
                b["state"] = "left"
                self.stats["guests_left_waiting"] += 1
                self.log(f"Guest {b['id']} probably left after waiting {self.now - b['arrived_at']} min.", "ALERT")

    def save_summary(self) -> None:
        path = self.log.path.replace(".log", "-summary.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"stats": self.stats, "notices": [{k: v for k, v in n.items() if k != "ai"} for n in self.notices],
                       "blocked": sorted(self.blocked), "blocked_floors": sorted(self.blocked_floors),
                       "bookings": {k: {kk: vv for kk, vv in b.items() if kk not in ("ai_need", "event_fields")}
                                    for k, b in self.bookings.items()}},
                      f, indent=2, default=str)
        self.log(f"Summary saved to {path}. Log: {self.log.path}")


CONSOLE_HELP = """Console commands (type and press Enter while it runs):
  status | rooms | bookings [all] | msgs           show state
  assign <booking> <room>   /  move <booking> <room>
  clean <room...>   repair <room...>
  reply <message_id> <topic,topic> <y|n escalate> <text...>
  block <room...> / unblock <room...> / blockfloor <n...> / unblockfloor <n...>
  evacuate [off]      move guests out of blocked rooms/floors
  cleanblocked on|off   (send cleaners to closed rooms or not)
  cleaners <n>   repairs on|off   rps <n>   header Name: value   base <url>
  call <METHOD> </path> [json]     raw API call, e.g. call GET /status
  pause | resume | quit"""


def main() -> None:
    ap = argparse.ArgumentParser(description="Run the hotel by itself through the hotel API.")
    ap.add_argument("--base", default=os.environ.get("HOTEL_BASE_URL", DEFAULT_BASE))
    ap.add_argument("--key", default=os.environ.get("HOTEL_API_KEY"))
    ap.add_argument("--rps", type=float, default=4.0, help="max API requests per second (limit is 5)")
    ap.add_argument("--tick", type=float, default=0.5, help="seconds between loop turns")
    ap.add_argument("--rooms-every", type=float, default=1.5, help="seconds between /rooms refreshes")
    ap.add_argument("--preassign", type=int, default=30,
                    help="assign a room this many hotel minutes before arrival (0 = only on arrival)")
    ap.add_argument("--ai-wait", type=float, default=6.0, help="real seconds to wait for the AI before using rules")
    ap.add_argument("--no-ai", action="store_true")
    ap.add_argument("--model", default=os.environ.get("ANTHROPIC_MODEL", "claude-haiku-5-5"))
    ap.add_argument("--insecure", action="store_true", help="skip TLS certificate checks")
    ap.add_argument("--logs", default="logs")
    args = ap.parse_args()
    if not args.key:
        sys.exit("Set HOTEL_API_KEY (or pass --key).")
    log = Log(args.logs)
    api = Api(args.base, args.key, log, rps=min(args.rps, 4.5), insecure=args.insecure)
    brain = Brain(None if args.no_ai else os.environ.get("ANTHROPIC_API_KEY"), args.model, log)
    hotel = Hotel(api, brain, log, args)
    try:
        hotel.run()
    except KeyboardInterrupt:
        hotel.log("Stopped by you (Ctrl+C).")
        hotel.save_summary()


if __name__ == "__main__":
    main()
