import contextlib
import io
from pathlib import Path
import tempfile
import tomllib
import unittest
from unittest.mock import patch

import configure

BASE = """
[HTTP]
Port = 17000
[HTTP.APIForService]
Enable = false
[HTTP.APIForService.BasicAuth]
existing = "example"
[DB]
DSN = "center only"
[Redis]
Address = "redis:6379"
[Alert.Heartbeat]
EngineName = "default"
[Alert.Alerting]
NotifyConcurrency = 6
[Alert.Alerting.GlobalWebhook]
Enable = false
[[Pushgw.Writers]]
Url = "http://metrics"
"""


class ConfigTest(unittest.TestCase):
    def test_roles_and_secrets(self):
        password = 'private"key'
        center, worker = map(tomllib.loads, configure.render(BASE, password))
        service = center["HTTP"]["APIForService"]
        self.assertTrue(service["Enable"])
        self.assertEqual(service["BasicAuth"], {configure.USER: password})
        self.assertEqual(worker["CenterApi"]["BasicAuthPass"], password)
        self.assertEqual(worker["CenterApi"]["BasicAuthUser"], configure.USER)
        self.assertNotIn("DB", worker)
        self.assertNotIn("Pushgw", worker)
        self.assertEqual(center["DB"], tomllib.loads(BASE)["DB"])
        self.assertEqual(center["Redis"], worker["Redis"])
        self.assertEqual(center["Alert"]["Alerting"], worker["Alert"]["Alerting"])
        mq = center["Alert"]["RocketMQ"]
        other = worker["Alert"]["RocketMQ"]
        self.assertEqual(mq["Role"], "producer")
        self.assertEqual(other["Role"], "consumer")
        for field in ["NameServers", "Topic", "ConsumerGroup"]:
            self.assertEqual(mq[field], other[field])

    def test_existing_enabled_users_are_kept(self):
        source = BASE.replace("Enable = false", "Enable = true", 1)
        center, _ = configure.render(source, "secret")
        users = tomllib.loads(center)["HTTP"]["APIForService"]["BasicAuth"]
        self.assertEqual(users["existing"], "example")
        self.assertEqual(users[configure.USER], "secret")

    def test_private_configs_are_stable(self):
        with tempfile.TemporaryDirectory() as tmp:
            bridge = Path(tmp)
            state = bridge / ".rocketmq"
            base = bridge / "etc-nightingale" / "config.toml"
            base.parent.mkdir()
            base.write_text(BASE)
            with patch.multiple(configure, BRIDGE=bridge, STATE=state), \
                    patch("configure.os.umask"), contextlib.redirect_stdout(io.StringIO()):
                configure.main()
                worker = state / "dispatcher" / "config.toml"
                first = worker.read_text()
                configure.main()
            self.assertEqual(worker.read_text(), first)
            self.assertEqual(base.read_text(), BASE)
            for path in [worker, state / "center.toml"]:
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)


if __name__ == "__main__":
    unittest.main()
