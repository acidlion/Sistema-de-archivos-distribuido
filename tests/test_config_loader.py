import json
import os
import tempfile
import unittest
from unittest import mock

from common.config_loader import ConfigError, load_config, parse_addr


def write_cfg(directory, data):
    path = os.path.join(directory, "config.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(data, fh)
    return path


class ConfigLoaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_project_config_is_valid(self):
        cfg = load_config()
        self.assertEqual(cfg.block_size, 1_048_576)
        self.assertEqual(cfg.replication_factor, 2)
        self.assertEqual((cfg.heartbeat_interval, cfg.failure_timeout), (3, 9))
        self.assertTrue(50 <= cfg.capacity_mb <= 100)
        self.assertEqual(cfg.capacity_bytes, cfg.capacity_mb * 1024 * 1024)

    def test_partial_file_is_merged_with_defaults(self):
        path = write_cfg(self.tmp.name, {"datanode": {"capacity_mb": 90}})
        cfg = load_config(path)
        self.assertEqual(cfg.capacity_mb, 90)
        self.assertEqual(cfg.storage_dir, "espacioCompartido")      # valor por defecto
        self.assertEqual(cfg.coordinator_addr, ("127.0.0.1", 5000))

    def test_capacity_out_of_range(self):
        for bad in (49, 101, 0, -5, "70", 70.5):
            with self.subTest(capacity=bad):
                path = write_cfg(self.tmp.name, {"datanode": {"capacity_mb": bad}})
                with self.assertRaises(ConfigError):
                    load_config(path)

    def test_capacity_limits_are_accepted(self):
        for ok in (50, 100):
            path = write_cfg(self.tmp.name, {"datanode": {"capacity_mb": ok}})
            self.assertEqual(load_config(path).capacity_mb, ok)

    def test_block_size_must_be_exactly_1mb(self):
        with self.assertRaises(ConfigError):
            load_config(write_cfg(self.tmp.name, {"block_size": 4096}))

    def test_failure_timeout_must_exceed_heartbeat(self):
        with self.assertRaises(ConfigError):
            load_config(write_cfg(self.tmp.name, {"heartbeat_interval": 5, "failure_timeout": 5}))

    def test_invalid_json_and_missing_file(self):
        bad = os.path.join(self.tmp.name, "bad.json")
        with open(bad, "w") as fh:
            fh.write("{ no es json")
        with self.assertRaises(ConfigError):
            load_config(bad)
        with self.assertRaises(ConfigError):
            load_config(os.path.join(self.tmp.name, "nope.json"))

    def test_env_override_for_coordinator(self):
        with mock.patch.dict(os.environ, {"DFS_COORDINATOR": "10.0.0.7:5555"}):
            self.assertEqual(load_config().coordinator_addr, ("10.0.0.7", 5555))

    def test_parse_addr(self):
        self.assertEqual(parse_addr("192.168.1.5:6001"), ("192.168.1.5", 6001))
        for bad in ("localhost", "host:", ":80", "host:abc", "host:70000"):
            with self.assertRaises(ConfigError):
                parse_addr(bad)


if __name__ == "__main__":
    unittest.main()
