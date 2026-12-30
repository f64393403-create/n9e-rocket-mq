#!/usr/bin/env python3
"""Render private configs for the bridge stack using Python 3.11+."""

import json
import os
from pathlib import Path
import re
import secrets
import tempfile
import tomllib

BRIDGE = Path(__file__).resolve().parents[1]
STATE = BRIDGE / ".rocketmq"
USER = "n9e_dispatch"
HEADER = re.compile(r"(?m)^[ \t]*\[{1,2}([\w.]+)\]{1,2}[ \t]*(?:#.*)?$")


def render(source, password):
    base = tomllib.loads(source)
    api = base["HTTP"]["APIForService"]
    # Do not activate sample credentials when the service API was disabled.
    users = dict(api.get("BasicAuth", {})) if api["Enable"] else {}
    users[USER] = password
    auth = "\n".join(f"{json.dumps(k)} = {json.dumps(v)}" for k, v in users.items())

    # Retain the center's original DB, TSDB, agent and UI settings. The
    # independent dispatcher only needs Redis and any static alerting settings.
    headers = list(HEADER.finditer(source))
    center = source[:headers[0].start()]
    shared = ""
    for i, match in enumerate(headers):
        name = match[1]
        end = headers[i + 1].start() if i + 1 < len(headers) else len(source)
        section = source[match.start():end]
        if name not in ("HTTP.APIForService", "HTTP.APIForService.BasicAuth", "Alert.RocketMQ"):
            center += section
        if name in ("Redis", "Alert.Alerting") or name.startswith(("Redis.", "Alert.Alerting.")):
            shared += section

    mq = """
[Alert.RocketMQ]
Enable = true
NameServers = ["rmqnamesrv:9876"]
Topic = "n9e-alert-events"
ConsumerGroup = "n9e-alert-dispatch"
"""
    center += f"""
[HTTP.APIForService]
Enable = true
[HTTP.APIForService.BasicAuth]
{auth}
{mq}
Role = "producer"
ProducerConcurrency = 8
SendTimeoutMs = 3000
OutboxPath = "/var/lib/nightingale/alert-rocketmq.db"
OutboxMaxBytes = 134217728
"""
    engine = base["Alert"]["Heartbeat"]["EngineName"]
    dispatcher = f"""[Global]
RunMode = "release"

[Log]
Dir = "logs"
Level = "INFO"
Output = "stdout"

[HTTP]
Host = "0.0.0.0"
Port = 19000
ExposeMetrics = true
ShutdownTimeout = 30

[CenterApi]
Addrs = ["http://nightingale:17000"]
BasicAuthUser = "{USER}"
BasicAuthPass = {json.dumps(password)}
Timeout = 9000

[Alert.Heartbeat]
EngineName = {json.dumps(engine)}

[Alert.EvalLog]
Disable = true

{shared}
{mq}
Role = "consumer"
RetryDelayLevels = [3, 4, 5, 6, 7, 8, 9, 10]
"""
    for text in (center, dispatcher):
        tomllib.loads(text)
    return center, dispatcher


def write_config(path, text):
    # Use an atomic replacement so a restart cannot read a partial file.
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as tmp:
        tmp.write(text)
    os.replace(tmp.name, path)


def main():
    os.umask(0o077)
    (STATE / "dispatcher" / "script").mkdir(parents=True, exist_ok=True)
    worker = STATE / "dispatcher" / "config.toml"
    password = secrets.token_urlsafe(32)
    if worker.exists():
        password = tomllib.loads(worker.read_text())["CenterApi"]["BasicAuthPass"] or password
    center, dispatch = render((BRIDGE / "etc-nightingale/config.toml").read_text(), password)
    write_config(STATE / "center.toml", center)
    write_config(worker, dispatch)
    print("Prepared private producer and dispatcher configs in .rocketmq/")


if __name__ == "__main__":
    main()
