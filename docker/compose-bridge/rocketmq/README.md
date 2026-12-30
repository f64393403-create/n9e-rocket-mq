# RocketMQ in the Nightingale bridge stack

The [Compose overlay](../docker-compose.rocketmq.yaml) runs one center in
producer mode, two independent `n9e-alert` dispatchers, a RocketMQ 5.3.3
NameServer and one broker. Both dispatchers share `n9e-alert-dispatch`.
The broker and NameServer use an internal Docker network. The overlay
keeps the existing host ports and adds no new published ports.

This is a **single-host deployment**. The producer outbox and broker store
use separate Docker volumes on the same host. The broker uses synchronous
disk flush. A host or disk failure can still interrupt delivery. For host
failover, use a replicated RocketMQ cluster and durable storage on separate
failure domains. See the [delivery guarantees and replay procedure](../../../doc/api/alert-rocketmq.md).

## Prepare a new deployment

Use Docker Compose v2, Python 3.11+ and Linux binaries built from this
checkout. The base image supplies the existing agents, integrations and
Python environment. Compose mounts the two local binaries read-only.
A stock Nightingale image alone does not include this checkout's changes.

Build on a machine with enough free space for the Go cache. For a release
build, stage the matching frontend and optional embedded assets as in
[the release workflow](../../../.goreleaser.yaml). These development build
commands use the checked-in frontend and default build tags. If the checkout
has no reachable release tag, the version defaults to `v0.0.0-rocketmq.<commit>`.

```sh
# From the repository root
mkdir -p docker/compose-bridge/.rocketmq/bin
chmod 700 docker/compose-bridge/.rocketmq
base="$(git describe --tags --match 'v[0-9]*' --abbrev=0 2>/dev/null || printf 'v0.0.0')"
version="${base}-rocketmq.$(git rev-parse --short=12 HEAD)"
flags="-s -w -X github.com/ccfos/nightingale/v6/pkg/version.Version=$version"
CGO_ENABLED=0 go build -trimpath -ldflags "$flags" -o docker/compose-bridge/.rocketmq/bin/n9e ./cmd/center
CGO_ENABLED=0 go build -trimpath -ldflags "$flags" -o docker/compose-bridge/.rocketmq/bin/n9e-alert ./cmd/alert
```

Before upgrading an existing installation, back up MySQL and keep its
previous image available for rollback. The center migrates the receipt
table on startup. Configure the bridge stack's database, Redis, credentials
and access restrictions before exposing it to traffic.

```sh
cd docker/compose-bridge
python3 rocketmq/configure.py
```

The renderer reads `etc-nightingale/config.toml` and writes private configs
under `.rocketmq/`. It enables the center service API with a generated
`n9e_dispatch` password and reuses it on later runs. Credentials from an
already enabled service API are preserved. It copies Redis and static
alerting settings to the dispatcher. Keep the generated files private.
Restrict access to the center's service API to trusted clients.

To enable the overlay for ordinary `docker compose` commands, set this
line in the bridge directory's local `.env` file. Preserve other settings.

```dotenv
COMPOSE_FILE=docker-compose.yaml:docker-compose.rocketmq.yaml
```

Run the remaining commands from `docker/compose-bridge`.

```sh
docker compose config --quiet
docker compose up -d --wait
docker compose ps -a
docker compose port nightingale 17000
```

For an installed stack, use `docker compose up -d --no-recreate --wait`
to start missing or stopped services while leaving healthy containers
alone. Use `docker compose --dry-run up -d` to preview replacements before
an upgrade. A full update can restart dependent services, including Categraf.

The `rmq-store-init` and `rmq-init` jobs should exit successfully. They
prepare the broker volume, eight event queues and four retry queues.
Rerun `python3 rocketmq/configure.py` after changing the base TOML.
Recreate the application containers after changing the generated configs
or replacing the binaries. This also reloads bind mounts replaced by an
atomic rename.

```sh
docker compose up -d --wait --force-recreate --no-deps nightingale
docker compose up -d --wait --force-recreate --no-deps dispatcher
```

## Check delivery

```sh
docker compose exec -T rmqbroker bash /etc/n9e-mq/run.sh admin consumerConnection -n rmqnamesrv:9876 -g n9e-alert-dispatch
docker compose exec -T rmqbroker bash /etc/n9e-mq/run.sh admin consumerProgress -n rmqnamesrv:9876 -g n9e-alert-dispatch
docker compose exec -T rmqbroker bash /etc/n9e-mq/run.sh admin topicStatus -n rmqnamesrv:9876 -t '%DLQ%n9e-alert-dispatch'
docker compose logs --tail=50 nightingale dispatcher rmqbroker
```

Expect two clients subscribed to `n9e-alert-events` and its retry topic.
The DLQ may be absent until the first exhausted event. Monitor consumer
lag, the producer's `n9e_alert_rocketmq_outbox_bytes`, and the
`n9e_alert_rocketmq_events_total` counters on all three application
containers. Dispatcher metrics are on port 19000 inside Docker.

The outbox limit is 128 MiB of pending payloads per producer. Size it
for peak alert rate and the longest expected outage. Allow extra room
for database pages, logs and the broker's 72-hour retention. Configure
storage alerts well ahead of the broker's
[disk pressure thresholds](https://github.com/apache/rocketmq/blob/rocketmq-all-5.3.3/store/src/main/java/org/apache/rocketmq/store/DefaultMessageStore.java#L2136-L2171).
This configuration disables forced early deletion of unexpired segments.
A full broker can stop accepting writes and a full producer outbox rejects
new admissions.

## Roll back

Quiesce new alerts. Wait for all outboxes, consumer lag and outstanding
delayed retries to drain, and review the DLQ. Confirm the prior image is
available locally. Stop the dispatcher and broker services, then restore
the base center with the original bind-mounted config.

```sh
docker compose stop dispatcher rmqbroker rmqnamesrv
docker compose -f docker-compose.yaml up -d --no-deps --pull never --force-recreate nightingale
```

Remove the overlay entry from the local `.env` to keep the original mode
on later restarts. Preserve the volumes and the private config directory.
Avoid `docker compose down -v` because it deletes the broker and outbox data.
