# Transactional outbox — Spring Boot · Postgres · Kafka

A small working proof of concept of the transactional outbox pattern. One
Spring Boot app writes orders to Postgres and publishes `order.created` to
Kafka, without ever being able to do one without the other.

```
POST /orders
     │
     │  ┌──────────── one transaction ────────────┐
     └─▶│  INSERT INTO orders   INSERT INTO outbox │
        └──────────────────────────────────────────┘
                              │  committed rows only
                              ▼
                          Relay (polls every 1s)
                              │  publish → wait for ack → mark published
                              ▼
                       topic: order.events
                              │
                              ▼
                    consumer → order_projection
```

---

## Requirements

- Docker (with `docker compose`)
- JDK 25+
- Maven

---

## Running it

```sh
make up        # postgres + kafka + kafka-ui, and the order.events topic
make migrate   # create the three tables
make build     # package the jar
make run       # api on :8081, relay and consumer in the same process
```

`make run` stays in the foreground. Open a second terminal for everything below.

Kafka UI: http://localhost:8080 · API: http://localhost:8081

To start over from an empty database and an empty topic:

```sh
make reset && make up && make migrate
```

---

## Testing it

```sh
make test
```

The integration tests boot the whole application — HTTP API, relay and consumer
— against a real Postgres and a real Kafka started by Testcontainers. Nothing is
mocked and nothing is stubbed: when a test asserts that an event reached the
topic, a broker really accepted it. Docker has to be running, but `make up` does
not: the tests bring up their own containers and throw them away afterwards.

Ten tests, about 20 seconds, in two classes:

**`OutboxEndToEndTests`** — the app running the way it runs in production, with
the relay on its own timer:

| Test | What it pins down |
|---|---|
| `anOrderIsWrittenPublishedAndProjected` | The whole round trip. The projection is built only from the topic, so a matching row there means the event really made it |
| `theMessageIsKeyedByOrderIdAndCarriesAStableEventId` | The published contract: key, `event_type` and `event_id` headers, payload shape |
| `everyConcurrentOrderIsProjectedExactlyOnce` | 50 orders over 8 threads all land, none twice — `make load` as an assertion |
| `aRolledBackTransactionLeavesNoOrderAndNoEvent` | No ghost event: the transaction that decided to publish rolls back, and nothing is published |
| `aRejectedOrderWritesNeitherRowNorEvent` | The same guarantee from the other side — the business write fails, so no event is queued |
| `theOutboxRefusesToWriteOutsideATransaction` | The runtime guard in `OutboxWriter` really fires |
| `aRedeliveredEventDoesNotDuplicateTheProjection` | The same event, sent to the topic twice, leaves one row unchanged |

**`OutboxBacklogTests`** — the relay's timer switched off, so every sweep is one
a test asked for. This is `make run RELAY=false` and a restart, without the
waiting:

| Test | What it pins down |
|---|---|
| `ordersCommitWhileTheirEventsWaitInTheOutbox` | Orders are committed and durable while nothing is published — the outbox buffering, in the open |
| `oneSweepDrainsTheWholeBacklog` | The relay comes back and the backlog goes out: no event lost, none invented |
| `aPublishedRowIsNeverClaimedAgain` | A row that has been through the relay is invisible to every later sweep |

Run one class or one test:

```sh
mvn -B test -Dtest=OutboxBacklogTests
mvn -B test -Dtest='OutboxEndToEndTests#aRolledBackTransactionLeavesNoOrderAndNoEvent'
```

`make build` skips the tests so it stays fast; `make test` is the one that runs
them.

### Watching it by hand

The tests cover the behaviour, but seeing the counts move is a different kind of
convincing. With `make run` going in another terminal:

```sh
make load N=50    # create 50 orders
make tables       # orders | unpublished | projected  ->  50 | 0 | 50
make consume      # tail order.events, keys and headers included
```

And with the relay switched off, the two halves come apart:

```sh
make run RELAY=false
make load N=10
make tables       # 10 orders, 10 unpublished, 0 projected
make outbox       # the backlog, and the age of the oldest unpublished event
```

Stop it, `make run` normally, and the relay drains the backlog within a second.

---

## Running it with Debezium instead of the relay

```sh
make up
make migrate
make connector
make run-cdc
```

`published_at` is no longer updated: the replication slot tracks what has been
published, not the table.

Run the relay or the connector, never both.

| Setting | Value |
|---|---|
| `wal_level` | `logical` (in `docker-compose.yml`) |
| `plugin.name` | `pgoutput` |
| `slot.name` | `outbox_slot` |
| `table.include.list` | `public.outbox` |
| `snapshot.mode` | `no_data` |

The `EventRouter` SMT maps `aggregate_id` to the message key, `payload` to the
value, and `event_id` / `event_type` to headers, on topic `order.events`.

Replication slot state:

```sh
make psql
> SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained FROM pg_replication_slots;
```

---

## Make targets

`make help` lists them all. In full:

### Infrastructure

| Target | What it does |
|---|---|
| `make up` | Start postgres, kafka and kafka-ui, then create the `order.events` topic |
| `make down` | Stop everything, keep the data |
| `make reset` | Stop everything **and wipe the volumes** |
| `make migrate` | Apply `migrations/*.sql` in order |
| `make topic` | Create `order.events` with 3 partitions (idempotent) |
| `make ps` | Container status |
| `make logs` | Follow the container logs |
| `make psql` | Interactive `psql` shell on the database |

### Application

| Target | What it does |
|---|---|
| `make build` | Compile and package `target/outbox-pattern.jar` (skips tests) |
| `make test` | Run the integration tests — starts its own Postgres and Kafka |
| `make run` | Run api + relay + consumer |
| `make run RELAY=false` | Same, with the relay disabled — events pile up in `outbox` |
| `make run-cdc` | api + consumer with the relay off |

### Change data capture

| Target | What it does |
|---|---|
| `make connector` | Register the Debezium outbox connector |
| `make connector-status` | Connector and task state |
| `make connector-rm` | Delete the connector |

### Watching it work

| Target | What it does |
|---|---|
| `make load N=50 C=8` | Create N orders with C parallel curls (defaults: `N=20 C=8`) |
| `make tables` | Row counts on both sides of the topic — they should match |
| `make outbox` | Unpublished / published counts and the age of the oldest unpublished event |
| `make consume` | Tail `order.events` from the beginning, with keys and headers |

Overridable variables: `DB` (default `outbox`), `TOPIC` (default `order.events`),
`N` and `C` for `make load`, `RELAY` for `make run`.

---

## The code

| File | What it is for |
|---|---|
| `order/OrderService.java` | The business write and the outbox row, in one `TransactionTemplate` callback |
| `outbox/OutboxWriter.java` | The outbox INSERT, plus a runtime check that a transaction is actually open |
| `outbox/Relay.java` | Claim → publish → mark → commit, on a 1s timer |
| `consumer/OrderProjectionConsumer.java` | `@KafkaListener` with manual acks and an idempotent upsert |
| `order/Order.java` | The order, and the published event payload — the same shape |
| `order/OrderController.java` | `POST /orders`, `GET /orders/{id}` |
| `OutboxProperties.java` | `outbox.*` settings |
| `migrations/*.sql` | `orders`, `outbox`, `order_projection` |
| `src/test/java/dev/outbox/` | The integration tests, and the Testcontainers base class they share |

The four invariants everything here serves:

1. The outbox INSERT and the business write happen in **one transaction**.
2. The relay **never** participates in that transaction — it only reads
   committed rows.
3. Mark-as-published happens **after** the broker acknowledges, never before.
4. Every event carries a **stable id** that survives redelivery, so consumers
   can deduplicate.

The producer settings in `application.yaml` (`acks=all`, `retries=0`) are
correctness decisions rather than tuning, and are commented in place.

---

## Troubleshooting

| Symptom | Cause |
|---|---|
| `make test` fails before any test runs | Docker is not running — the tests start their own containers |
| `make migrate` or `make load` fails with a connection error | Infrastructure is not up — run `make up` first |
| `make run` fails at startup on the database | Migrations were not applied — run `make migrate` |
| `unpublished` never drops to 0 | The relay is off (`RELAY=false`) or the app is not running |
| `projected` lags behind `orders` forever | The consumer is not running, or the topic is missing — run `make topic` |
| Port 5432, 8080, 8081 or 9092 already in use | Something else is bound to it; stop it or change the mapping |
| `make connector` fails to connect | Kafka Connect is not up yet — `make ps` and wait for `outbox-connect` to be healthy |
| Connector state is `FAILED` | `make connector-status` prints the trace. Most often `wal_level` is still `replica` — `make reset && make up` |
| Every event arrives twice | The relay and the connector are both running — use `make run-cdc`, not `make run` |
| Disk filling up with no connector running | An orphaned replication slot — re-register the connector, or `SELECT pg_drop_replication_slot('outbox_slot')` |

---

## What this leaves out

A POC, not a production outbox: no concurrent relays (the claim is a plain
`SELECT` — `FOR UPDATE SKIP LOCKED` is the fix), no retry/backoff/DLQ, no
retention on the `outbox` table, ~1s of publish latency from polling, no
metrics, and no monitoring of replication-slot lag. Each is a real concern;
none of them is the pattern itself.
