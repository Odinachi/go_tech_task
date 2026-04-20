# In-memory pub/sub broker (Go take-home)

This repo implements the **Event Queue** take-home: an in-memory message broker with publish–subscribe behavior, written in Go.

## What I built

Three main pieces work together:

1. **`Broker`** – Holds an append-only, in-memory log of messages. Messages are never removed from the broker in this phase; the broker is the source of truth for order and history.

2. **`Publisher`** – Wraps a broker and appends one message per `Publish` call. Multiple publishes are supported; order in the slice matches publication order.

3. **`Subscriber`** – Binds to a broker and, after the first successful `Subscribe()`, reads messages **in order** using a **private read offset**. Each subscriber has its own offset, so many subscribers can read the same stream independently.

Concurrency is handled with a `sync.RWMutex` on the broker (writers lock exclusively; reads use the read lock) and a mutex per subscriber around offset updates.

## How this maps to the requirements

| Requirement | How it is satisfied |
|-------------|---------------------|
| Broker stores messages | `Broker.messages []Message` with `Message` as `any` (strings in the demo; extensible to other types). |
| Publisher writes to broker | `Publisher.Publish` → `broker.appendMessage`. |
| Subscriber reads from broker | `Subscriber.Next` reads by index and advances that subscriber’s offset. |
| Subscribe only once | `sync.Once` in `Subscribe()`; later calls do nothing and do **not** reset the offset. |
| Multiple publishes | Any number of `Publish` calls; order preserved. |
| Process in publish order | Sequential indices in the broker log; each subscriber reads increasing offsets. |
| Consume each message at most once **per subscriber** | `Next` increments offset only after a successful read. |
| Multiple subscribers | Each `Subscriber` has its own `offset`. |
| Each subscriber has its own read position | Offsets are per struct instance, not global. |

The assessment scenario expects **10** messages visible to each subscriber and **20** printed lines total. That implies subscribers read from the **start of the retained log** when they first subscribe, so a subscriber that joins after the first five publishes still sees `msg-1` … `msg-5` plus everything published afterward.

## Project layout

| File | Purpose |
|------|---------|
| `broker.go` | Broker, `Message` type, append and indexed read. |
| `publisher.go` | Publisher type and `Publish`. |
| `subscriber.go` | Subscribe-once, `Next`, `DrainAll` (demo helper that prints until caught up). |
| `main.go` | Demo matching the PDF sequence (5 publish → sub1 + subscribe ×2 → 5 publish → sub2 + subscribe ×2 → drain both). |

## Run

```bash
go run .
```

You should see 10 lines per subscriber and the summary line reporting `sub1=10 sub2=10`.

## Notes for the follow-up interview

- **`Next` is non-blocking** today: if there is no message at the current offset, it returns `ok == false`. A natural extension is blocking reads (channels, `sync.Cond`, or context-aware waits).
- **Retention** is unbounded in this phase; production systems often cap history or use segments.
- Comments in the source call out design choices where the spec mattered (subscribe once, per-subscriber offset, retained log).
