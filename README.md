# Kafka in 5 minutes (Python)

Tiny producer + consumer so you can see the core idea:

**Producer writes → Kafka stores → Consumer reads**

```
┌──────────┐      topic: greetings      ┌─────────────────┐
│ Producer │ ──── append messages ────► │     Kafka       │
└──────────┘                            └────────┬────────┘
                                                 │
                          ┌──────────────────────┼──────────────────────┐
                          ▼                      ▼                      │
                   group: learners         group: shouters              │
                   (consumer.py)        (consumer_shouter.py)           │
                   print raw msg         shout text UPPERCASE           │
```

## Mental model

| Concept | Plain English |
|---|---|
| **Broker** | The Kafka server (we run one in Docker) |
| **Topic** | A named stream/log of messages (`greetings`) |
| **Partition** | A topic is split into ordered shards (we use 1) |
| **Offset** | Position of a message inside a partition (`0, 1, 2…`) |
| **Producer** | Writes messages to a topic |
| **Consumer** | Reads messages from a topic |
| **Consumer group** | Team of consumers sharing the work; Kafka tracks their progress |

Kafka is **not** a queue that deletes messages when read. It is an **append-only log**. Consumers just move a bookmark (offset) forward.

## Run it

### 1. Start Kafka

```bash
docker compose up -d
```

Wait a few seconds for the broker to be ready.

### 2. Install Python deps

```bash
uv sync
```

### 3. Start both consumers (two terminals)

```bash
uv run python consumer.py           # group: learners  → prints raw messages
uv run python consumer_shouter.py   # group: shouters  → prints UPPERCASE text
```

Both read the **same topic**; different groups mean each gets every message.

### 4. Send messages (third terminal)

```bash
uv run python producer.py
```

You should see both consumers react to the same 5 greetings.

## What happens if there is an error?

`consumer.py` processes each message before committing its offset:

1. A valid message is processed and then committed.
2. An invalid message or business-logic error is moved to `greetings.dlq`.
3. The offset is committed only after Kafka confirms the DLQ write.
4. If Kafka or the DLQ is unavailable, the consumer stops without committing the
   current message, so it can be retried.

To watch failed messages:

```bash
uv run python consumer_dlq.py
```

To create a test failure, send a message whose text starts with `FAIL`.

### Stop Kafka

```bash
docker compose down
```

## Try these experiments

1. **Run producer twice** — consumer gets 10 messages total (Kafka kept the old ones).
2. **Stop consumer, produce more, start consumer again** — it resumes from where it left off (same `group_id`).
3. **Change `GROUP` in `consumer.py`** to a new name — it re-reads from the beginning (`auto_offset_reset="earliest"`).
