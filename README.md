# Private messaging with four NoSQL systems

A small working backend for a WhatsApp-style chat: group chats, several devices per user, and
delivery to people who were offline. It uses Kafka, Cassandra, MongoDB and Redis, each for the one
job it is good at.

The hard case it solves: a message goes to a 5,000-member group, many members are offline, the
sender's phone retries, and some devices receive the same message twice. **Everyone must still see
it exactly once, in the right order.**

## How it works

```mermaid
flowchart LR
    P[Sender's phone] -->|same ID on every retry| G[Gateway]
    G -->|is it a member?| M[(MongoDB<br/>chats, members, positions)]
    G -->|seen this ID?| R[(Redis<br/>recent IDs, rate limit, presence)]
    G -->|accepted| K[[Kafka<br/>event log]]
    K --> W[Writer<br/>gives each message a number]
    W --> C[(Cassandra<br/>messages)]
    C --> S[Sync]
    M --> S
    S -->|only what was missed| D[Other devices]
```

| System | Job | Why this one |
|---|---|---|
| Kafka | Log of every accepted event | Keeps each chat in order and absorbs bursts |
| Cassandra | Messages | Many writes, always read in order within one chat |
| MongoDB | Chats, members, device positions | Flexible documents and a unique index on members |
| Redis | Recent IDs, rate limit, who is online | Fast, and the data may expire |

Four ideas do most of the work:

1. **The phone creates the message ID**, and every retry reuses it. Redis catches most duplicates.
   Cassandra catches the rest with `INSERT ... IF NOT EXISTS`, even when Redis is down.
2. **Each message is stored once per chat**, not once per member. Devices fetch what they missed.
3. **Each device has a position**: the last number it confirmed. It only moves forward.
4. **Store first, commit after.** If the writer crashes, Kafka sends the event again and storing it
   twice changes nothing.

## Run it

You only need [Docker](https://docs.docker.com/get-docker/), with about 3 GB of free memory.

```bash
docker compose up -d --wait                    # start the databases (the first time takes a few minutes)
docker compose run --rm app                    # the demo with a 5,000-member group
docker compose run --rm app python -m pytest   # the 22 tests, against the real databases
docker compose down -v                         # stop and delete everything
```

Output of the demo:

```
1. Created a group with 5,000 members

2. The network is bad, so the phone sends the same message 3 times
   Gateway answers: accepted, duplicate, duplicate

3. The sender writes 199 more messages while everybody is offline
   Stored 200 rows in 4.6 s
   One inbox per member would need 999,800 rows

4. A member comes back online, but the first confirmation is lost
   Received 200, then 200 again. Ignored 200 duplicates
   Messages on the screen: 200

5. The same member opens a laptop, which has its own position
   The laptop received 200, the phone received 0

6. The sender edits message 1 and deletes message 2
   The phone now shows: ['Exam moved to Tuesday!', '(deleted)', 'message 3']

7. Ticks for message 1: {'delivered': 1, 'read': 1}
```

## The code

| File | What it does |
|---|---|
| `messaging/stores.py` | Connects to the four systems, creates tables and indexes |
| `messaging/gateway.py` | Checks a message and writes it to Kafka |
| `messaging/writer.py` | Reads Kafka, numbers each message, stores it in Cassandra |
| `messaging/sync.py` | Gives devices what they missed; delivered and read ticks; presence |
| `messaging/groups.py` | Chats and members |
| `messaging/device.py` | A simulated phone, used by the demo and the tests |
| `tests/` | Retries, crashes, Redis down, order, offline devices, permissions |

## Limits

- **Not a load test.** It runs one copy of each database on one computer. The design targets 500
  million accounts, but nothing here proves that scale.
- **No encryption.** Messages are stored as plain text. A real app would encrypt them on the phone.
- **The gateway trusts the user name it is given.** There is no login.
- **Not built from the design:** WebSocket connections, name search (Elasticsearch), media files and
  the separate pending list for small chats.
- **Kafka keeps the original text of a deleted message** until its log expires.
- If two writers handle the same chat for a moment, while Kafka moves work between them, a device
  could fetch a later message before an earlier one is stored, and miss the earlier one.

## Credits

The **design** was made by a team of three students for the NoSQL Database course at ESIB, Saint
Joseph University of Beirut (December 2026). It was a design and a presentation.

The **code** in this repository was written afterwards, in January 2027, by Claude (an AI assistant)
from that design, at the request of Hassan Jaafar.
