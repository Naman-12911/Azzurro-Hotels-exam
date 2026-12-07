# Hotel autopilot

A program that runs a 20-room hotel by itself through the hotel system's API. It gives arriving guests rooms, keeps rooms clean, answers guest messages, books repairs, and handles the mid-day notice.

It's one Python file (`autopilot.py`) and uses only the standard library, so there's nothing to install. AI is optional. With an Anthropic key it reads comments, messages and the notice better; without one it uses its own rules.

## Run it

```bash
export HOTEL_API_KEY=your-key            # Windows PowerShell: $env:HOTEL_API_KEY="your-key"
export ANTHROPIC_API_KEY=your-ai-key     # optional
python3 autopilot.py
```

1. Start a day on the hotel's page.
2. Start the program. It reads everything that has happened so far, then keeps up.
3. Leave the terminal open. When the notice comes it prints a `!!!!` banner and beeps.
4. The program stops by itself when `/status` says the day is over. Logs are in `logs/`.

Useful options:

| Option | What it does |
|---|---|
| `--preassign 30` | Assign a room this many hotel minutes before the guest arrives (`0` = only once they arrive) |
| `--no-ai` | Rules only, even if an AI key is set |
| `--rps 4` | Maximum requests per second (the limit is 5, so it stays under it) |
| `--insecure` | Skip TLS certificate checks (only if your Python can't verify the certificate) |

## While it runs: console commands

Type a command and press Enter. This is how you act by hand during the notice.

```
status | rooms | bookings [all] | msgs                 see what's going on
assign <booking> <room>   move <booking> <room>
clean <room...>   repair <room...>
reply <message_id> <topic,topic> <y|n> <text...>      y/n = escalate
block <room...>   unblock <room...>   blockfloor <n>   unblockfloor <n>
evacuate [off]                                         move guests out of blocked rooms/floors
cleanblocked on|off   cleaners <n>   repairs on|off   rps <n>
header Name: value    base <url>                       if the notice changes how to call the API
call GET /status      call POST /clean {"room": 304}   any API call by hand
pause | resume | quit
```

## How it decides

Every half second the program:

1. **Reads new events** from `/events?after=…` and keeps its own picture of every booking. Events are newer than the hourly `/bookings` report, so event data always wins over the report.
2. **Gives rooms.** Guests who are already waiting come first, then guests arriving in the next 30 hotel minutes. Each booking gets three kinds of requirements:
   - **Must**: the booked type or bigger. `step_free` (or a comment like "wheelchair" or "can't do stairs") means floor 1.
   - **Asked in the comment**: for example "extra bed" (family room), "baby cot" (at least a double), "high floor" (floor 3–4), "not ground floor" (floor 2–4), or "same floor as X".
   - **Nice to have**: for example children (a bigger room if one is spare) or "quiet" (a higher floor).
   
   Rooms that break a *must* are never used. Among the rest, each room gets a score. Breaking a comment request costs a lot, and so do these, by smaller amounts: an unnecessarily big room, a floor-1 room for a guest who doesn't need one (step-free guests may need it), and the last family room when a family is coming.
   
   If the only free room ignores a comment, it waits a little if a matching room is being cleaned. Otherwise it assigns the best room rather than let the guest walk out after 30 minutes.
3. **Cleans.** It sends up to 2 cleaners (or fewer after a notice) to dirty, empty rooms. Rooms that a waiting or arriving guest needs go first, then the oldest dirty room (4-hour rule). Closed rooms are still cleaned, but last. It never sends a cleaner into a room where a guest is staying.
4. **Answers messages.** Safety messages go first (30-minute limit), others within 2 hours. Topics come from the AI if it's on, with rules as a safety net. `escalate` is set by a fixed rule, not by the AI: true when `refund` or `safety` is among the topics, false otherwise. The reply text is a fixed template per topic, so it never promises money back. It only says the manager will decide.
5. **Repairs.** If a message says something is broken, it queues a repair for that room. There is one repair person, so the queue runs safety first, then by deadline.
6. **Moves guests only with a good reason:** the notice closes their room, a booking change makes their room unsuitable, or they ask to move because something is broken, noisy or unsafe.
7. **The notice.** It prints the notice in a banner and works out the deadline. It reads the notice with rules, plus the AI if it's on, into actions: close rooms or floors, move guests out, change the number of cleaners, slow down the API, assign or clean specific rooms. It applies those at once and prints what it did. Anything it can't handle, you do with the console commands above.

The API is old and fragile, so every request goes through one throttled client. It allows at most 4 requests a second, has a 15-second timeout, and retries with back-off on 429, 5xx and network errors. It doesn't retry other 4xx answers.

## Files

- `autopilot.py`: the program.
- `mock_hotel.py`: a **fake** copy of the API built from the brief, to test offline. It isn't the real system, and the real field names and scoring may differ.

  ```bash
  python3 mock_hotel.py --minutes 12 --port 8077 &
  HOTEL_API_KEY=test python3 autopilot.py --base http://127.0.0.1:8077/api/hotel/v1 --no-ai
  ```
- `logs/run-*.log`: what it did and why. `logs/api-*.jsonl` has every API call and answer. `*-summary.json` is the end-of-day state.

## After your first practice day

The brief doesn't show exact JSON shapes, so the program reads answers defensively. After the first practice day, check the log for `WARN` lines (`Unknown event type`, refused calls). `logs/api-*.jsonl` shows the real answers, so any field names to adjust will be clear there.
