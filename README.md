# mini-mq

A small message broker (a tiny Kafka) written in TypeScript, over plain TCP.

## What it does

mini-mq lets producers publish messages to **topics** and lets consumers read
them through **consumer groups**, the same model Kafka uses:

- A **topic** is split into **partitions**. Each partition is an ordered,
  append-only log, persisted to disk as newline-delimited JSON.
- When you publish with a **key**, the key is hashed to pick a partition, so
  all messages with the same key stay in order on one partition. Publishing
  without a key round-robins across partitions to spread the load.
- A **consumer group** stores one committed offset per partition. Every group
  sees every message (pub/sub between groups), while members of one group
  share the work.
- Offsets only move when a consumer **commits** them, so messages are not
  lost if a consumer crashes mid-batch: at-least-once delivery.

The wire protocol is newline-delimited JSON, so you can even talk to the
broker with `nc` (netcat) - no client library required.

## How it works

```
producer --TCP--> MqServer --> protocol.handle --> Broker --> PartitionLog(s) --> *.log files
consumer --TCP-->    (line framing, JSON)   (topics, offsets)   (append/read)
```

Every request is one JSON object per line; every response is one line:
`{ "ok": true, "data": ... }` or `{ "ok": false, "error": "..." }`.

### Example session (with netcat)

```
$ node -e "import('./src/server.ts').then(m => new m.MqServer('./data').listen(6464))" &
$ nc 127.0.0.1 6464
{"cmd":"create","topic":"orders","partitions":3}
{"ok":true,"data":{"topic":"orders","partitions":3}}
{"cmd":"pub","topic":"orders","key":"cust-1","value":"order-1: $27"}
{"ok":true,"data":{"partition":1,"offset":0}}
{"cmd":"poll","group":"billing","topic":"orders"}
{"ok":true,"data":{"messages":[{"topic":"orders","partition":1,"offset":0,"key":"cust-1","value":"order-1: $27","ts":...}]}}
{"cmd":"commit","group":"billing","topic":"orders","partition":1,"offset":1}
{"ok":true,"data":{"committed":true}}
```

## Key files

| File | What is inside |
| --- | --- |
| `src/log.ts` | `PartitionLog` - the append-only log for one partition, with JSONL persistence and reload on startup. |
| `src/broker.ts` | `Broker` - topics, key-hash partition assignment (djb2), round-robin for keyless messages, per-group committed offsets. |
| `src/protocol.ts` | The command set (`create`, `pub`, `poll`, `commit`, `topics`, `offsets`) and request validation. |
| `src/server.ts` | `MqServer` - TCP server with line buffering and framing. |
| `src/client.ts` | `MqClient` - a promise-based client: `createTopic`, `publish`, `consume` (poll + commit). |
| `src/demo.ts` | A full end-to-end demo: two producer patterns, two consumer groups, offset commits. |
| `test/*.test.ts` | 12 tests: log offsets and persistence, partition assignment, group semantics, and a full TCP integration test. |

## How to run

Needs Node.js 22.6 or later (it runs TypeScript directly - no build step,
no dependencies).

```bash
# run the test suite
node --test test/*.test.ts

# run the end-to-end demo
node src/demo.ts
```

## What I learned

- Why keyed partitioning gives per-key ordering while still scaling out.
- How consumer-group offsets turn a simple log into at-least-once delivery.
- Line-framing a TCP byte stream (messages can arrive split across chunks).
- That Node 22 can run TypeScript directly (erasable syntax only - no
  parameter properties or enums), which keeps a small project build-free.

## Notes and limits

- In-memory offset store: partition data survives a restart (JSONL files),
  but committed group offsets reset. A next step is persisting offsets.
- Single broker, no replication - this is a learning project, not production
  infrastructure.

## AI assistance

This project was designed and written with assistance from an AI pair
programmer (Instinct), including code, tests and this README. The architecture
decisions and verification (running the tests and demo) were done for real;
treat it as assisted work, not purely hand-written code.
