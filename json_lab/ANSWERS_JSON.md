# Part II — Answers (JSON)

## Task 1 — From CSV to JSON

**Field names**
The CSV header names are kept (`transaction_id`, `user_id`, `amount`, `timestamp`): they are already clear and in `snake_case`. Rows are stored as JSON Lines (one object per line), which maps to one Kafka message per line.

**Data types**
`transaction_id` and `user_id` are integers, `amount` is a number (float), and `timestamp` is an ISO 8601 string (`2024-01-01T10:00:20`).

## Task 2 — JSON Producer

**Valid serialization**
The producer uses a `value_serializer` (`json.dumps`) so every message is valid JSON encoded in UTF-8. The key is the `user_id`, so each user's events stay in the same partition and in order.


## Task 3 — JSON Consumer

**Parsing and field extraction**
A `value_deserializer` (`json.loads`) turns each message back into a dictionary. Fields are read by name instead of by column position as with CSV.

## Task 4 — Schema Evolution

**Changes made**
v2 adds two fields (`schema_version`, `currency`) and v3 removes `timestamp`. A message without `schema_version` is treated as v1.

**Consumer behavior**
Adding fields is backward compatible: the consumer ignores unknown fields. Removing a field breaks any consumer that reads it (`KeyError: 'timestamp'`), so the consumer uses `event.get()` with a default value to handle every version.

## Task 5 — Topic Derivation

**Topics**
`transactions.json.raw` stores every event, and `transactions.json.filtered` only stores transactions with `amount >= 400`.

**Routing**
A router consumes the raw topic and re-publishes matching events to the filtered topic, keeping the original key. With 600 raw events (3 schema versions), 111 events were routed.

## Task 6 — Replay & Debugging

**Replay**
A consumer without a group, positioned with `seek_to_beginning()`, re-reads the whole raw topic each time without committing offsets. Resetting the router group's offsets to the beginning replays the history with a new rule (threshold 450 → 63 events).

**Debugging**
Searching for one `transaction_id` returns all its versions with their exact partition and offset. This makes it easy to see which event and which schema version caused a problem.

**Kafka as an event log**
Events are appended and never modified by reads, so the filtered topic can be fully rebuilt from the raw topic at any time.

## Reflection Questions

**Why is JSON better than CSV for streaming?**
JSON is self-describing: each value has a name and a type, so the consumer does not depend on column positions. Fields can be added without breaking existing consumers.

**What problems does schema evolution introduce?**
Producers and consumers are updated at different times, so a topic contains messages with several schema versions. Removing or renaming a field, or changing its type, can break consumers that are not ready for it.

**Why is Kafka often used as a source of truth?**
Kafka keeps an ordered, immutable and replayable log of events. Any derived view (filtered topic, database, report) can be recomputed from it after a bug fix or a rule change.
