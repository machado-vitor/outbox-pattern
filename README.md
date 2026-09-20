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

## The same outbox, read by Debezium instead

The relay polls. Change data capture reads the write-ahead log, so the same
outbox rows reach the same topic with no query against the table at all.
Nothing in `src/` changes — the relay is simply switched off and Debezium takes
its place.

```sh
make up          # now also starts kafka connect on :8083
make migrate
make connector   # register the debezium postgres connector
make run-cdc     # api + consumer, relay OFF
make load N=5
make tables      # orders 5 | unpublished 5 | projected 5
```

`unpublished` staying at 5 is the point, not a bug: nobody is updating
`published_at` any more. The WAL is the record of what was published, and the
connector's replication slot is the bookmark into it.

**Run one or the other, never both.** With the connector registered and the
relay on, every event is published twice — once by each. `make run-cdc` is
`make run RELAY=false` with a name that says why.

### What makes it work

| Piece | Why |
|---|---|
| `wal_level=logical` in `docker-compose.yml` | The default (`replica`) logs enough to recover a crash, not enough to reconstruct rows. Without it the connector cannot start |
| `plugin.name=pgoutput` | Postgres' built-in logical decoding output plugin — no extension to install |
| `slot.name=outbox_slot` | The replication slot is the connector's durable position in the WAL. It survives `make connector-rm`, which is what makes a restart resume rather than replay |
| `table.include.list=public.outbox` | Only the outbox is captured. `orders` changes are private to the service |
| `snapshot.mode=no_data` | An outbox is a queue, not state. Replaying every historical row on first start would republish events that already went out |

The `EventRouter` SMT is what turns a raw CDC row event into the same message
the relay produced. Mapped onto this project's column names in
`connect/outbox-connector.json`:

| SMT option | Column | Becomes |
|---|---|---|
| `table.field.event.key` | `aggregate_id` | The Kafka message key |
| `table.field.event.payload` | `payload` | The message value, unwrapped from Debezium's `before`/`after` envelope |
| `table.fields.additional.placement` | `event_id`, `event_type` | The two headers the consumer reads |
| `route.topic.replacement` | — | Pinned to `order.events`, so the existing consumer and the existing topic still apply |

The published contract is byte-for-byte what the relay produced — same key,
same payload, same `event_id` and `event_type` headers — which is why
`OrderProjectionConsumer` did not need a line changed. Debezium adds its own
`__debezium.context.*` headers alongside; the consumer ignores them.

### Where the two differ

Latency drops from ~1s of polling to as fast as the WAL is read. The outbox
table is never queried, so it costs nothing to have millions of rows in it —
but nothing prunes it either, and `published_at` is now dead weight. The
failure modes move: a stopped connector leaves its replication slot behind,
and Postgres will not recycle WAL a slot still needs, so a connector that stays
down long enough fills the disk. That is the real operational trade of CDC, and
`make connector-rm` deliberately leaves the slot in place so it is visible:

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
| `make run-cdc` | api + consumer with the relay off, for when Debezium is publishing |

### Change data capture

| Target | What it does |
|---|---|
| `make connector` | Register the Debezium outbox connector on Kafka Connect (idempotent) |
| `make connector-status` | Connector and task state |
| `make connector-rm` | Delete the connector — the replication slot stays behind on purpose |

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
| Connector state is `FAILED` | `make connector-status` prints the trace. Most often `wal_level` is still `replica` — `make reset && make up` recreates Postgres with the right flags |
| Every event arrives twice | The relay and the connector are both running — use `make run-cdc`, not `make run` |

---

## What this leaves out

A POC, not a production outbox: no concurrent relays (the claim is a plain
`SELECT` — `FOR UPDATE SKIP LOCKED` is the fix), no retry/backoff/DLQ, no
retention on the `outbox` table, ~1s of publish latency from polling, no
metrics. Each is a real concern; none of them is the pattern itself. The CDC
alternative is here (see above), but only as a POC too: one connector, no
schema registry, no monitoring of replication-slot lag.
