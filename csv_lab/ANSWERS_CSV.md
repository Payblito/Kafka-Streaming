# Part I — Answers (CSV)

## Dataset

**Row → message mapping?**
One CSV row = one message: the value is the raw row encoded in UTF-8, and the key is the `user_id`. The header is not sent.

## Task 2 — Topic Design

**Topic name: `transactions.csv.raw`**
The name states the content (`transactions`), the format (`csv`) and the state of the data (`raw`, not validated).

**Partitions: 3 (replication factor 1)**
The volume is small, so 3 partitions are enough to test parallelism with 3 consumers in one group. The `user_id` key spreads the 11 users across partitions and keeps each user's transactions in order.

## Task 5 — Offsets & Replay

**Restart with the same group**
The group has committed its offset in Kafka and resumes after the last message read.

**Change of group**
A new group has no committed offset, so it reads all 200 messages again from the beginning.

## Task 6 — Consumer Groups

**Several consumers in the same group**
Kafka assigns one partition to each consumer: each one receives only part of the messages, and together they add up to 200.

**After increasing to 6 partitions**
Up to 6 consumers can read in parallel.

## Task 7 — Ordering Guarantees

**Ordering within a partition**
It is always preserved: 0 out-of-order messages within a partition, out of 200 messages read.

**Ordering across multiple partitions**
Global order is broken: 2 out-of-order messages with 3 partitions, versus 0 with a single-partition topic.

**Explanation**
Kafka guarantees ordering only within a partition, not across partitions. It is a trade-off: a single partition keeps global order but removes parallelism, while the `user_id` key guarantees order per user.

## Reflection Questions

**Why does Kafka not care about CSV structure?**
Kafka carries byte arrays without interpreting them. Serialization, parsing and validation are the responsibility of the producer and the consumer.

**What problems arise from CSV in streaming systems?**
There is no schema and no types: missing values, invalid types and truncated rows go through without any error. A separator inside a value breaks parsing, and Kafka does not deduplicate rows that are sent twice.

**Why are offsets critical?**
They record the read position of each group in each partition. They let a consumer resume after a stop without losing or duplicating messages, and they let several independent groups read the same topic.
