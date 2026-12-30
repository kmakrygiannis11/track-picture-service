# Track Picture Service

An event-driven backend that consumes position updates of air tracks from the Kafka topic
`track-updates` and maintains two views of them:

- **Picture** – the latest valid known state of every track.
- **History** – every unique valid update of every track.

Incoming messages may be duplicated, invalid or out of order. Both views are exposed through a read-only REST API.

Stack: Java 25, Spring Boot 4.2, Apache Kafka 4.4 (KRaft), PostgreSQL 18, Flyway, Docker Compose.

## Contents

1. [How to run](#1-how-to-run)
2. [Architecture](#2-architecture)
3. [REST API](#3-rest-api)
4. [Key decisions and their trade-offs](#4-key-decisions-and-their-trade-offs)
5. [Assumptions](#5-assumptions)
6. [Requirements coverage](#6-requirements-coverage)
7. [Limitations and what is out of scope](#7-limitations-and-what-is-out-of-scope)
8. [Possible future improvements](#8-possible-future-improvements)

## 1. How to run

The only prerequisite is Docker with Docker Compose. Everything is built inside containers.

```bash
# 1. Start PostgreSQL, Kafka and the service (first run builds the image, takes a few minutes)
docker compose up --build -d

# 2. Wait until the service answers
curl http://localhost:8080/actuator/health

# 3. Send the sample scenario (valid, out-of-order, duplicate, conflicting and invalid messages)
docker compose run --rm producer

# 4. Look at the result
curl http://localhost:8080/picture
curl http://localhost:8080/tracks/TRK-ALPHA
curl http://localhost:8080/tracks/TRK-ALPHA/history
```

The producer prints every message it sends and, at the end, what the service is expected to do with it.
It can be run any number of times; timestamps are relative to "now", so each run adds new updates.

| What | Where |
|---|---|
| Swagger UI | http://localhost:8080/swagger-ui.html |
| Health, including consumer lag | http://localhost:8080/actuator/health |
| Service log (rejections, conflicts) | `docker compose logs -f track-service` |

Rejected messages, with the rejection reason in a header:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 --topic track-updates.dlt --from-beginning \
  --formatter-property print.headers=true --timeout-ms 5000
```

Stop everything and delete the data:

```bash
docker compose down -v
```

### Rebuilding the Picture from the topic

```bash
# bash
PICTURE_REBUILD_ID=2026-12-29-a docker compose up -d track-service

# PowerShell
$env:PICTURE_REBUILD_ID = "2026-12-29-a"; docker compose up -d track-service; Remove-Item Env:PICTURE_REBUILD_ID
```

The rebuild id is any name that has not been used before. The service empties the Picture table, once per
id, and reads the `track-updates.validated` topic again from its first message. Run
`docker compose up -d track-service` afterwards to start it again without the id. Leaving the id in place
does not empty the Picture again, but every restart would read the whole topic again for nothing.

### Running the tests

```bash
cd track-service
./mvnw test          # Windows: .\mvnw.cmd test
```

Needs JDK 25. The integration test starts a real PostgreSQL and a real Kafka with Testcontainers, so it also
needs a running Docker; without Docker it is skipped and the unit tests still run.

### Running the service from an IDE

Start only the infrastructure with `docker compose up -d postgres kafka kafka-init` and run
`TrackPictureApplication`. The defaults in `application.yml` point to `localhost`.

## 2. Architecture

![Architecture of the Track Picture Service](docs/architecture.svg)

The three components are modules (packages) of one Spring Boot application. Each has its own Kafka consumer
group, so each progresses, fails and retries independently of the others.

| Package | Responsibility |
|---|---|
| `ingest` | Reads `track-updates`, validates each message once, forwards it to the validated topic or to the dead-letter topic. |
| `picture` | Applies valid updates to the latest state per track; computes the status; rebuild. |
| `history` | Stores every unique valid update; detects duplicates and conflicts. |
| `api` | The three read-only endpoints. |
| `health` | Consumer-lag health indicator. |
| `domain`, `config` | The `TrackUpdate` message type and the configuration properties. |

`track-producer` is a separate small Java program (plain `kafka-clients`, no Spring) that plays the external system.

### Configuration

All in `track-service/src/main/resources/application.yml`, overridable with environment variables.

| Property | Default | Meaning |
|---|---|---|
| `tracks.topics.inbound` / `validated` / `dead-letter` | `track-updates` / `track-updates.validated` / `track-updates.dlt` | Topic names |
| `tracks.ingest.max-future-skew` | `1m` | How far in the future a timestamp may be before the message is rejected |
| `tracks.picture.stale-after` | `30s` | Age of the latest measurement after which a track is `STALE` |
| `tracks.picture.drop-after` | `5m` | Age after which a track is `DROPPED` |
| `tracks.picture.rebuild-id` | empty | Name of a rebuild; when set, the Picture is emptied once per id and rebuilt from the validated topic |

## 3. REST API

| Endpoint | Returns |
|---|---|
| `GET /picture` | Latest state of all tracks, sorted by `trackId`. Includes stale and dropped tracks; the `status` field tells them apart. |
| `GET /tracks/{trackId}` | Latest state of one track. `404` if the track is not in the Picture. |
| `GET /tracks/{trackId}/history` | All unique valid updates of the track in chronological order. Optional `from` (inclusive) and `to` (exclusive), ISO-8601 instants such as `2026-06-01T10:00:00Z`. `404` if no update of the track was ever stored, `200` with `[]` if the range is empty, `400` if a bound is not a timestamp or `from` is after `to`. |

```json
{
  "trackId": "TRK-ALPHA",
  "timestamp": "2026-06-01T10:00:05Z",
  "latitude": 38.1,
  "longitude": 23.9,
  "altitude": 10500.0,
  "heading": 270.5,
  "identity": "FRIEND",
  "status": "ACTIVE"
}
```

History entries have the same fields without `status`. `altitude` and `heading` are `null` when the update
did not report them. Errors are returned as RFC 9457 problem details (`application/problem+json`).

## 4. Key decisions and their trade-offs

### Kafka as the messaging system

The requirements map directly onto what a partitioned log offers: messages with the same key are read in
order (per-track ordering without global ordering), a consumer group can read the topic again from the
beginning (rebuild, replay), and several consumer groups read the same topic independently (Picture and
History). A classic queue broker such as RabbitMQ removes a message once it is consumed, so replay and
independent readers need extra machinery.

*Trade-off:* Kafka is heavier to run and to understand than a queue. Delivery is at-least-once, so every
consumer has to tolerate seeing a message twice.

### PostgreSQL for both views

The History needs durable storage, uniqueness per `(trackId, timestamp)` and range queries by time, which is
what a relational table with a unique constraint gives. The Picture is kept in the same database instead of
in memory: it survives a restart without any replay, and the unique constraint on `track_id` plus an
optimistic-lock `version` column guard against concurrent writers.

*Trade-off:* every Picture read and write is a database round trip, slower than an in-memory map, and one
database is a shared point of failure for both views. For the expected load this is the simpler choice.

### One validation stage and an internal "validated" topic

The raw topic is validated once, in the ingest module. Valid updates are republished to
`track-updates.validated` with `trackId` as the key; invalid ones go to `track-updates.dlt`. Picture and
History consume only the validated topic.

- Validation logic and its rejection log exist in one place instead of in every consumer.
- Per-track ordering no longer depends on how the external producer keys its messages: the service keys
  the validated topic itself.
- The validated topic is the clean source of truth for rebuilding the Picture.

*Trade-off:* one more hop and one more topic. Valid data is stored twice in Kafka, and the validated topic
is kept forever (`retention.ms=-1`), so it grows without bound.

### Modules of one application, not separate processes

Ingest, Picture and History are packages with their own consumer groups inside one deployable. The
boundaries are the topics, so any of them can be moved to its own process later without changing the
messaging design.

*Trade-off:* they are deployed and scaled together.

### Identity of a message: `(trackId, timestamp)`

Two messages with the same track and timestamp are the same update. If all other fields match it is a
duplicate and is ignored. If they differ it is a **conflict**: the first one stored is kept, the later one
is dropped with a `WARN` log.

*Trade-off:* a source cannot correct an update by resending it with the same timestamp.

### Picture: the newest sensor timestamp wins

An update replaces the stored state only if its timestamp is strictly newer. Older updates and updates with
the same timestamp leave the Picture untouched, which makes redelivery and replay harmless: applying the
same set of updates in any order, any number of times, gives the same Picture.

### History: insert once

The History looks up `(trackId, timestamp)` and inserts only if nothing is stored. The unique constraint on
those two columns is the safety net if two consumers ever insert the same update concurrently: the second
insert fails, the message is retried and is then recognised as a duplicate.

### No accepted update is lost

- A consumer commits its offset only after the message has been processed.
- The ingest stage waits for the broker to acknowledge the write (`acks=all`) before it moves on.
- When processing fails because of infrastructure (database or broker unavailable), the message is retried
  every second, without limit. The partition waits, so nothing is skipped and per-track order is kept.
- Invalid messages are normal flow, not errors: they never block a partition.
- A consumer group that starts for the first time reads from the beginning of the topic
  (`auto-offset-reset=earliest`), so messages published while the service was down are processed.

*Trade-off:* an infrastructure failure stops the affected partition until it is resolved (head-of-line
blocking) instead of skipping messages. Delivery is at-least-once, not exactly-once; the idempotent
consumers above are what make that acceptable.

### Stale and dropped are computed at read time, from the sensor timestamp

`status` is a function of the age of the latest measurement: `ACTIVE`, then `STALE` after `stale-after`,
then `DROPPED` after `drop-after`. Nothing is stored or scheduled for it, so it is always consistent and
comes out the same after a rebuild. `GET /picture` returns all tracks, dropped ones included; a track is
never removed from the Picture.

*Trade-off:* age is measured against the service clock, so the clocks of the sources are assumed to be
synchronised with it. An update that arrives late is stale or dropped immediately.

### Rebuild is an explicit recovery tool

Because the Picture is persistent, a normal restart does not start empty and needs no replay. The rebuild
covers the cases where the table can no longer be trusted (a bug in the ordering rule, a restored backup,
manual changes): it empties the table and replays the validated topic. The table is emptied first because
replay only replaces older states; a wrong row with a newer timestamp would otherwise survive.

A rebuild is requested with an id, not with an on/off flag, so that it stays correct with more than one
instance. A simple flag would make every instance empty the whole table at its own startup while reading
again only its own partitions, so an instance that starts later would delete what the others had already
rebuilt. Instead, the id is recorded in the `picture_rebuild` table in the same transaction that empties the
Picture. The primary key lets only the first instance through; the others wait for its commit, find the id
recorded and leave the table alone. A lock alone would not do: it prevents two instances from emptying at
the same moment, not one after the other.

While the id is set, a consumer reads from the beginning every partition it is given, every time it is
given one. Nothing is remembered in memory, so a partition that moves between instances can never be
skipped.

*Trade-off:* partitions may be read more than once (after a restart with the same id, or when a partition
moves to another instance). That costs time but cannot change the result, because applying updates is
insensitive to repetition. One more table in the schema.

### Smaller technical decisions

- **One `TrackUpdate` type** is the inbound message, the internal object and the History response, with Bean
  Validation annotations as the constraints of the data model. *Trade-off:* the internal model is coupled to
  the external message format.
- **Timestamps are truncated to microseconds**, the precision of the database, so the identity of an update
  is the same in memory, on the topic and in the table.
- **Flyway owns the schema**; Hibernate only validates that the entities match it.
- **The history query keeps `from` and `to` as nullable parameters**: `(cast(:from as Instant) is null or
  h.eventTime >= :from)`. The cast is there because of PostgreSQL: it cannot infer the type of a null
  parameter in `? is null` and rejects the query ("could not determine data type of parameter"). The
  alternative of default boundary dates was rejected to keep "no bound" expressed as null.
- **The existing index is enough for the history query**: the unique constraint on `(track_id, event_time)`
  is backed by an index on exactly the columns the query filters and sorts by.
- **Consumer lag** is exposed as the `consumerLag` component of `/actuator/health` (unprocessed messages per
  consumer group) and through the standard Kafka client metrics of the Actuator. The component only shows
  the numbers; it does not turn the health `DOWN` when the lag is high.

## 5. Assumptions

Made where the assignment leaves room for interpretation.

| Topic | Assumption |
|---|---|
| Identity of a message | `(trackId, timestamp)`; the assignment does not define a message id. |
| Same identity, different content | Treated as a conflict; the first update is kept. |
| "No updates received for a configurable period" | Interpreted as the age of the latest **sensor timestamp**, not the time the service last received a message. Source clocks are assumed synchronised. |
| Dropped tracks | Stay in the Picture and visible in `GET /picture` with `status: DROPPED`; the assignment asks to mark them, not to remove them. |
| Future timestamps | Invalid if more than `max-future-skew` (1 minute) ahead of the service clock. There is no lower bound on timestamps. |
| Timestamp format | ISO-8601 with a zone or offset; a non-UTC offset is accepted and converted to UTC. |
| Fields not in the data model | Ignored, since the model lists the fields a message has "at least". |
| `trackId` length | At most 128 characters. |
| `trackId` "non-empty" | A `trackId` that contains only whitespace is rejected as well. |
| `trackId` characters | The source is assumed to send ordinary text. A control character such as NUL (`\u0000`), which PostgreSQL cannot store, is not checked by validation; such a message would be retried without end and stop the Picture and the History until it is removed by hand. |
| Oldest timestamp | The source is assumed not to send timestamps before 4713 BC, the oldest PostgreSQL can store. This is not checked by validation either, with the same effect as above. |
| `identity` values | Case-sensitive: `friend` is rejected. |
| "Rebuild after a restart" | The Picture is persistent, so a normal restart needs no rebuild. The rebuild is run on demand, at startup, when a `rebuild-id` is set, and it reads the internal validated topic, not `track-updates`. |
| "Health endpoint that shows the consumer lag" | The lag is shown, not judged: the health stays `UP` whatever the lag is. |
| History filters | `from` inclusive, `to` exclusive; results in chronological order. |
| Unknown track | `404`. For the history, "unknown" means no update was ever stored for it. |
| `altitude`, `heading` | A newer update that does not report them sets them to `null` in the Picture: the Picture is the latest update, not a merge of updates. |

## 6. Requirements coverage

| Requirement | How it is covered |
|---|---|
| Consume `track-updates` | `ingest/TrackUpdateIngestListener` |
| Picture: latest state per track | `picture/PictureService`, table `track_picture` |
| History: all unique valid updates | `history/HistoryService`, table `track_history` |
| Justify storage and messaging choices | Section 4 |
| `GET /picture`, `GET /tracks/{id}`, `GET /tracks/{id}/history` | `api/TrackController` |
| Optional `from` / `to` | Implemented |
| Older update must not replace newer state | `picture/PictureOrderingRule` |
| Out-of-order valid updates kept in History | History inserts by identity, regardless of order |
| Processing order per track | Validated topic keyed by `trackId`; one partition is read by one consumer |
| Redelivery or replay must not change the Picture | Strictly-newer rule |
| No duplicates in History | Lookup by identity plus unique constraint |
| Picture and History need not update together | Separate consumer groups |
| No valid update lost | Commit after processing, unlimited retry, broker acknowledgements |
| Validation against the data model | `domain/TrackUpdate` constraints, `ingest/TrackUpdateValidator` |
| Invalid messages reach neither view | Only the validated topic feeds the views |
| Rejection reason logged | `WARN` log with topic, partition, offset and reason |
| Producer with valid, duplicate, out-of-order and invalid messages | `track-producer` (also sends a conflict) |
| Stretch: dead-letter topic | `track-updates.dlt`, reason and original position in headers |
| Stretch: stale / dropped | `picture/TrackStatusPolicy`, configurable thresholds |
| Stretch: rebuild Picture from the topic | `tracks.picture.rebuild-id`; see sections 1 and 4 |
| Stretch: unit tests for validation, ordering, idempotency | `TrackUpdateValidatorTest`, `PictureOrderingRuleTest`, `HistoryIdempotencyRuleTest` and others; 110 tests in total, including one end-to-end integration test |
| Stretch: metrics or health endpoint with consumer lag | `consumerLag` in `/actuator/health`, Kafka client metrics in `/actuator/metrics` |

## 7. Limitations and what is out of scope

**Validation**

- A numeric `timestamp` is accepted and read as epoch seconds instead of being rejected.
- Duplicate keys in a JSON object are not rejected; the last one wins.
- Type errors (a string where a number is expected) are reported one at a time, while constraint violations
  of a message are reported all together.

**Picture and rebuild**

- During a rebuild the Picture is incomplete until the replay finishes, and the API serves it as it is.
- The rebuild id should be removed by hand after the run. If it stays, nothing is emptied again, but every
  restart and every rebalance reads the validated topic again from the beginning.
- All instances must be started with the same rebuild id. An instance without it does not read its
  partitions again.

**Operations**

- Single Kafka broker with replication factor 1, no TLS, no authentication on Kafka or on the API.
- The service was built and tested as a single instance. Consuming and the rebuild are designed to work with
  more instances (Kafka assigns each partition to one of them; see section 4), which was tried by hand with
  two instances only.
- An infrastructure failure blocks the affected partition until it is resolved (retry without limit).
- Nothing is ever deleted, so everything grows without bound: the validated topic, the history table, and
  the Picture table, which keeps one row for every track ever seen, dropped ones included.
- The dead-letter topic is write-only: there is no tool to inspect or replay it beyond the Kafka CLI.
- A conflict is only written to the log (`WARN`); there is no metric or alert for it.
- The consumer-lag health indicator asks Kafka on every call to `/actuator/health`.

**API**

- No pagination: `GET /picture` and the history return everything that matches.
- Unexpected errors (`500`) use the default Spring Boot error body, not problem details.

**Testing**

- The rebuild (with one and with two instances) and the "database down" behaviour were verified by hand
  with Docker Compose. The automated tests cover only the "empty once per rebuild id" rule, not the replay
  of the topic.

**Deliberately out of scope**

- Security (authentication, authorisation, TLS) and high availability (Kafka replication, database failover).
- Exactly-once processing with Kafka transactions; idempotent consumers were chosen instead.
- A monitoring and alerting stack, a user interface, and CI/CD or deployment other than Docker Compose.

## 8. Possible future improvements

- Keeping the tables lean. For the Picture: a scheduled job that removes the tracks that have been `DROPPED`
  for longer than a retention period. For the History: moving updates older than a retention period out of
  the main table, for which partitioning the table by time would help. In both cases the rows can be
  archived first (for example to Elasticsearch or cold storage) instead of simply being deleted.
- A configurable lag limit above which the `consumerLag` health component reports `DOWN`, so that a consumer
  that is stuck or too slow is noticed without reading the numbers. A rebuild, which has the whole topic to
  read again, would need to be excluded from it.
- A metric that counts conflicts, and alerting on it and on consumer lag (Prometheus and Alertmanager).
- Pagination for the Picture and the History.
- A cache or in-memory copy of the Picture in front of the database if read latency matters.
- Tooling to inspect and replay the dead-letter topic.
