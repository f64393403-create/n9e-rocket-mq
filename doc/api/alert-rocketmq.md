# Running separate alert producers and dispatchers with RocketMQ

RocketMQ is opt-in. Existing installations use the in-process event queue.
The switch covers all alerts, including critical alerts, repeats, recoveries
and events suppressed by a notify-only mute.

```text
n9e / n9e-edge / n9e-alert                       n9e-alert workers
  evaluation or HTTP ingress                        one clustered group
  mute, relabel, deduplicate                        claim at center
  durable local outbox ──► RocketMQ topic ────────► persist history and current state
                                 ▲                  route and send notifications
                                 │                         │
                                 └── broker delayed retry ◄┘
                                           │ exhausted or malformed
                                           ▼
                                    %DLQ%<consumer group>
```

## Deploy

For a single host using the existing Docker bridge stack, follow the
[Compose deployment and rollback guide](../../docker/compose-bridge/rocketmq/README.md).

1. Upgrade the center first. It migrates the `alert_event_delivery` table.
   Enable `[HTTP.APIForService]` on the center and configure private
   `[HTTP.APIForService.BasicAuth]` credentials for remote workers.
   Keep service endpoints on a trusted network.
2. Provision a dedicated ordinary topic on a RocketMQ cluster with a classic
   NameServer endpoint. Configure broker flush, replication and retention for
   the required durability and maximum outage. Allow production on the event
   topic and grant dispatchers access to the topic, consumer group and broker
   retries. Size the queue count for the desired number of workers.
3. Start dispatchers using the same topic and stable group. Use the
   [clustered consumption model](https://rocketmq.apache.org/docs/4.x/consumer/02push/)
   for all replicas. A fresh group starts at the earliest retained event.
   Another group would receive its own copy of the stream.
4. Switch evaluators and HTTP ingress nodes to the producer role. Route
   `/v1/n9e/event` and `/v1/n9e/make-event` traffic to producers only.
   Verify an alert and its recovery before scaling up.

Use separate configuration directories. Merge these sections into copies of
the shipped files and replace the example addresses.

**Producer** (for example, `n9e --configs etc.producer` using `etc/config.toml`)

```toml
[Alert.RocketMQ]
Enable = true
Role = "producer"
NameServers = ["mq-1.example:9876", "mq-2.example:9876"]
Topic = "n9e-alert-events"
ProducerConcurrency = 8
SendTimeoutMs = 3000
OutboxPath = "data/alert-rocketmq.db"
OutboxMaxBytes = 1073741824
```

**Dispatcher** (for example, `n9e-alert --configs etc.dispatch` using `etc/edge/edge.toml`)

```toml
[Alert.Alerting]
NotifyConcurrency = 10

[Alert.RocketMQ]
Enable = true
Role = "consumer"
NameServers = ["mq-1.example:9876", "mq-2.example:9876"]
Topic = "n9e-alert-events"
ConsumerGroup = "n9e-alert-dispatch"
RetryDelayLevels = [3, 4, 5, 6, 7, 8, 9, 10]
```

Set the dispatcher's `[CenterApi]` address and credentials, `[Redis]`, engine
name, and any static webhook settings for your deployment. Its caches must
have access to all rules, users and targets it dispatches. Consumer-only
nodes skip the evaluation ring, recording scheduler and event ingress.
They need no SQL connection. A producer-only center still serves the
persistence and notification record APIs.

For a single process using the broker, choose `Role = "both"` (the default
when enabled). For an ACL-enabled cluster set both `AccessKey` and `SecretKey`
on each client. The secret supports Nightingale's encrypted configuration
format. Protect the broker, outbox, logs and backups. Events can include
labels, callback credentials and rendered alert data.

## Delivery and failure handling

- The producer assigns one UUIDv7 per occurrence and synchronously commits a
  versioned JSON snapshot to a local bbolt outbox. HTTP success for a queued
  event means local durable acceptance. A bounded pool sends in the background,
  retaining the same message key and body until RocketMQ returns `SendOK`.
  Unconfirmed sends retry with exponential backoff and jitter up to 30 seconds.
  A restart resumes the file. Give each producer its own persistent volume.
  Keep its topic and cluster stable until the outbox is empty.
- `OutboxMaxBytes` limits pending payload bytes, default 1 GiB. Allow extra
  disk space for database pages, free space and transactions. A full outbox,
  disk error or envelope over 4 MiB rejects admission. HTTP callers should
  check `err` and retry failures. Scheduled evaluation logs the rejection
  and leaves the transition eligible on the next evaluation. A batch can
  partially succeed. Client resubmission creates new occurrence IDs.
- `NotifyConcurrency` bounds concurrent dispatch attempts across new and
  retry traffic in each process. The consumer waits for persistence and
  synchronous routes, including HTTP provider results and SMTP sends.
  Broker mode bypasses asynchronous webhook batching. A custom sender can
  report failure via `sender.NotifyRecord` or `sender.FailDelivery`.
- The center atomically writes the event and a delivery receipt. A worker
  leases it for 90 seconds and renews every 30 seconds. On failure it releases
  the lease and stores digests of successful routes so a retry can skip them.
  Completion precedes broker acknowledgment. Duplicate deliveries reuse the
  history ID. Event hashes group occurrences, including recoveries. Delivery
  across queues is unordered. A repeat for the same active incident keeps
  earlier failed routes eligible. A late obsolete occurrence stays in history
  without replacing newer current state or sending a stale notification.
- Delivery is **at least once**. A crash after an external service accepted a
  send and before the receipt update can repeat the send. A failed multi-user
  route can repeat earlier recipients within that route. Use idempotent
  receivers and self-healing actions. For persisted alerts, receivers can
  deduplicate by the stable event ID plus subscription and destination.
  Notification audit records follow the
  existing asynchronous recording path. Receipts expire after seven days
  without updates. Consider that window when replaying old messages.
- Each entry in `RetryDelayLevels` allows one more dispatch attempt. A
  provider can also retry its own requests within an attempt. Values are broker
  [delay levels](https://rocketmq.apache.org/docs/4.x/producer/04message3/),
  from 1 through 18, with up to 32 entries. For example, `[1, 3]` requests
  delays of 1 and 10 seconds with the standard broker schedule. Actual retry
  time also depends on group rebalancing and backlog. An empty list requests
  immediate dead-lettering on failure. Allow enough time to reclaim leases
  after a crash. Malformed or unsupported envelopes go straight to the DLQ.
  The broker handles retries through `%RETRY%<group>` and dead letters through
  `%DLQ%<group>`.

For sustained write-heavy deployments use MySQL or PostgreSQL. The SQLite
center serializes receipt writes to avoid concurrent write-lock upgrades.
Provider calls still run concurrently outside the database transaction.

## Monitor and recover

Inspect the Prometheus endpoint on each process and consumer lag on the
broker. The following metrics use the standard `n9e_alert_` prefix.
In RocketMQ mode, `n9e_alert_alerts_total` counts each occurrence on
acceptance by the producer, so retries do not inflate the alert count.

| Metric | What to watch |
| --- | --- |
| `rocketmq_outbox_bytes` | Rising pending bytes, remaining disk space and proximity to the configured payload limit |
| `rocketmq_in_flight` | Sustained saturation at `NotifyConcurrency` together with growing lag |
| `rocketmq_events_total{result="…"}` | Producer results `accepted`, `rejected`, `published`, `publish_retry` and consumer results `consumed`, `retry`, `dlq`, `duplicate`, `superseded` |

Page on rejections, persistent publish retries, lag and DLQ growth.
The `dlq` counter is a request to the broker. Verify DLQ offsets directly,
for example with the Broker tools.

```sh
mqadmin consumerProgress -n mq-1.example:9876 -g n9e-alert-dispatch
mqadmin topicStatus -n mq-1.example:9876 -t '%DLQ%n9e-alert-dispatch'
```

Inspect the original delivery ID, rule and failure. Fix the provider,
center connectivity or incompatible payload first. Use an authorized broker
tool to publish the selected original JSON body back to the event topic,
preserving `delivery_id` and its message key. Check the receipt, history,
callback and lag before replaying more. Avoid blanket retries of automation
tasks. To disable the transport, quiesce producers, drain outboxes, the event
topic and outstanding retries, then restore the in-process configuration.

## Internal center API

Both POST endpoints use the existing `/v1/n9e` service authentication and
JSON response envelope. A nonempty `err` indicates failure.

| Path | Request | Successful `dat` |
| --- | --- | --- |
| `/v1/n9e/event-delivery/claim` | `delivery_id`, attempt UUID `owner` and the event snapshot below | `event_id`, `state` (`dispatch`, `duplicate` or `superseded`) and `sent` route digests |
| `/v1/n9e/event-delivery/update` | `delivery_id`, `owner`, `action` (`renew`, `retry`, `complete`) and `sent` on retry | `true` |

The snapshot includes `event` in the existing alert JSON format, the original
database strings `raw_rule_config`, `raw_callbacks`, `raw_notify_channels`,
`raw_notify_groups`, `raw_tags`, `raw_original_tags`, `raw_annotations` and
the runtime fields `notify_muted`, `mute_id`, `last_muted_persist_time`,
`muted_persist_number`. The broker envelope adds `version = 1` and
`delivery_id`. Only the current owner may update an unfinished receipt.
Use the existing event ingress APIs for new alerts.

## Broker smoke test

With a disposable broker that allows automatic topic and group creation,
the following opt-in test publishes 100 alerts, stops the producer, starts
a consumer and exercises both a transient and a persistent failure.

```sh
N9E_ROCKETMQ_TEST_ADDR=127.0.0.1:9876 go test -count=1 -v -run '^TestRocketMQBrokerDelivery$' ./alert/queue
```

The test logs the unique group and DLQ name for inspection. The regular
Go suite uses local fakes and SQLite and requires no broker.
