# Nightingale with Apache RocketMQ

This fork of [Nightingale](https://github.com/ccfos/nightingale) runs **alert generation and notification dispatch in separate processes**. Nightingale evaluates rules against your monitoring data, and Apache RocketMQ carries firing alerts, repeats and recoveries to a pool of dispatchers. You can add dispatchers during a burst without adding rule evaluators.

[Quick start](#quick-start) · [Verify delivery](#verify-delivery) · [Deployment and rollback](docker/compose-bridge/rocketmq/README.md) · [Configuration and replay](doc/api/alert-rocketmq.md)

## How delivery works

```mermaid
flowchart TD
    P["Rule evaluation or HTTP ingress"] --> O["Producer · persistent outbox"]
    O --> T["RocketMQ topic · n9e-alert-events"]
    T --> D["n9e-alert dispatchers · n9e-alert-dispatch"]
    D -->|Success| A["Record completion and acknowledge"]
    D -->|Retryable failure| R["Delayed retry"]
    R --> D
    D -->|Invalid event or retries exhausted| L["Dead-letter queue"]
```

1. **Accept locally.** The producer writes each event and its delivery ID to a persistent outbox. HTTP success for a queued event confirms that write. A bounded worker pool retries publication with backoff until RocketMQ confirms the send.
2. **Dispatch independently.** Workers in one consumer group share the event queues. Each worker claims the event through the center API, which saves the alert and a delivery receipt. The worker routes notifications and records completion before acknowledging the message.
3. **Recover from failures.** Each entry in `RetryDelayLevels` selects a broker delay level for one retry. The Compose configuration allows eight retries. Workers skip routes already recorded as successful. Malformed messages and events that exhaust their retries go to the dead-letter queue (DLQ) `%DLQ%n9e-alert-dispatch` for inspection.

Delivery is **at least once**. A worker can crash after a receiver accepts a notification but before the center records success. Make receivers idempotent, especially when a notification triggers an automated action.

## Quick start

Use a fresh Linux host with Git, Go 1.25 or later, Python 3.11 or later, Docker Engine and Docker Compose v2. The [Compose overlay](docker/compose-bridge/docker-compose.rocketmq.yaml) starts one Nightingale center as the producer, two dispatchers, one NameServer and one broker alongside MySQL, Redis, VictoriaMetrics and Categraf.

> [!WARNING]
> Use an isolated host for this example. The base stack publishes ports 80, 3306, 6379, 8428 and 20090, uses example credentials and mounts the host filesystem into Categraf. Restrict access and change credentials before allowing other users to connect. RocketMQ stays on an internal Docker network.

Build both binaries from this fork. The overlay mounts them into the Nightingale containers. The setup script generates private service credentials and configuration files under `.rocketmq/`.

```sh
git clone https://github.com/f64393403-create/n9e-rocket-mq.git
cd n9e-rocket-mq/docker/compose-bridge
python3 rocketmq/configure.py
mkdir -p .rocketmq/bin
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o .rocketmq/bin/n9e ../../cmd/center
CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o .rocketmq/bin/n9e-alert ../../cmd/alert

export COMPOSE_FILE=docker-compose.yaml:docker-compose.rocketmq.yaml
docker compose config --quiet
docker compose up -d --wait
docker compose ps -a
```

Keep this shell open for the checks below. In a new shell, return to `docker/compose-bridge` and repeat the `export COMPOSE_FILE` command. The `rmq-store-init` and `rmq-init` jobs should exit with code 0. The center, both dispatchers, the NameServer and the broker should report `healthy`.

## Verify delivery

Open [Nightingale on localhost](http://localhost/) and sign in with the initial account `root` / `root.2020`. Change the password after signing in.

1. Add `http://victoriametrics:8428` as a Prometheus-compatible data source.
2. Create a test rule with the expression `vector(1) > 0` and a duration of zero. Attach a notification rule that sends firing and recovery messages to a test destination.
3. After the firing notification arrives, change the expression to `vector(0) > 0`. Confirm the recovery in the event history and at the destination, then disable the test rule.

Check the broker from the same Compose directory.

```sh
docker compose exec -T rmqbroker bash /etc/n9e-mq/run.sh admin consumerConnection \
  -n rmqnamesrv:9876 -g n9e-alert-dispatch
docker compose exec -T rmqbroker bash /etc/n9e-mq/run.sh admin consumerProgress \
  -n rmqnamesrv:9876 -g n9e-alert-dispatch
```

Expect two connected clients and lag returning to zero after the test. If delivery stalls, check `docker compose logs --tail=50 nightingale dispatcher rmqbroker` and follow the [DLQ inspection and replay procedure](doc/api/alert-rocketmq.md#monitor-and-recover).

## Configure and scale

RocketMQ is opt-in. Nightingale uses its in-process queue by default. To use an existing RocketMQ cluster, set `Enable = true` under `[Alert.RocketMQ]` and configure the same `NameServers` and `Topic` on each node. For separate dispatchers, enable `[HTTP.APIForService]` on the center and configure matching credentials in each dispatcher's `[CenterApi]` section.

| Role | Responsibility | Example configuration |
| --- | --- | --- |
| `producer` | Evaluate rules or accept HTTP events and publish from a private outbox | [Center](etc/config.toml) |
| `consumer` | Save alert state through the center API and send notifications to receivers | [Dispatcher](etc/edge/edge.toml) |
| `both` | Publish and consume in one process, the default when enabled | [Deployment guide](doc/api/alert-rocketmq.md#deploy) |

- **Throughput.** Keep replicas in the same `ConsumerGroup`. The overlay provisions eight event queues. `ProducerConcurrency` bounds parallel sends and `Alert.Alerting.NotifyConcurrency` bounds concurrent dispatch attempts per worker process, including retries.
- **Backpressure.** Watch consumer lag, `n9e_alert_rocketmq_outbox_bytes`, `n9e_alert_rocketmq_in_flight` and `n9e_alert_rocketmq_events_total`. The Compose outbox holds up to 128 MiB of pending payloads. A full outbox rejects new events.
- **Durability.** The example uses synchronous broker flush and separate outbox and broker volumes on one host. For host failover, use a replicated RocketMQ cluster and independent persistent storage. Preserve the volumes when stopping the stack with `docker compose stop`.

## Development

Run `go test ./...` from the repository root. The regular suite needs no broker. The [broker smoke test](doc/api/alert-rocketmq.md#broker-smoke-test) exercises 100 alerts, delayed retries and dead-letter handling against a disposable broker with automatic topic and group creation enabled.

See the [Nightingale documentation](https://n9e.io/docs) for data sources, dashboards, alert rules and notification channels. This fork retains Nightingale's [Apache License 2.0](LICENSE).
