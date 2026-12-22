import json
import threading
import unittest
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import urlopen

from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from devin_daemon.config import Config
from devin_daemon.daemon import Daemon, health_server, sample_emit
from devin_daemon.redaction import redact


class ConfigTests(unittest.TestCase):
    def test_defaults_and_protocol(self):
        self.assertEqual(Config.from_env({}).endpoint, "http://localhost:4317")
        self.assertEqual(Config.from_env({"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf"}).endpoint,
                         "http://localhost:4318")

    def test_invalid_configuration(self):
        for env in (
            {"OTEL_EXPORTER_OTLP_PROTOCOL": "http/json"},
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "******localhost:4317"},
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:99999"},
            {"OTEL_EXPORTER_OTLP_HEADERS": "invalid"},
            {"OTEL_EXPORTER_OTLP_CLIENT_KEY": "/missing"},
            {"DEVIN_BATCH_SIZE": "9", "DEVIN_BATCH_QUEUE_SIZE": "8"},
            {"DEVIN_EXPORT_TIMEOUT_MS": "0"},
            {"LOG_LEVEL": "nope"},
        ):
            with self.subTest(env=env), self.assertRaises(ValueError):
                Config.from_env(env)


class RedactionTests(unittest.TestCase):
    def test_nested_keys_and_inline_values(self):
        result = redact({"API_KEY": "private", "nested": [{"authorization": "******"}],
                         "message": '****** token: abc {"secret":"hidden"}'})
        self.assertEqual(result["API_KEY"], "[REDACTED]")
        self.assertEqual(result["nested"][0]["authorization"], "[REDACTED]")
        for value in ("hunter2", "abc", "hidden"):
            self.assertNotIn(value, result["message"])


class FakeTelemetry:
    def __init__(self):
        self.events = []
        self.calls = []

    def emit(self, event):
        self.events.append(event)

    def shutdown(self, timeout):
        self.calls.append(timeout)
        return True


class LifecycleTests(unittest.TestCase):
    def test_drains_queue_rejects_late_events_and_flushes(self):
        telemetry = FakeTelemetry()
        daemon = Daemon(Config.from_env({}), telemetry=telemetry)
        daemon.start()
        for i in range(10):
            self.assertTrue(daemon.submit("event", {"token": "private", "index": i}))
        self.assertTrue(daemon.shutdown())
        self.assertFalse(daemon.submit("late"))
        self.assertEqual(len(telemetry.events), 10)
        self.assertTrue(all(e["attributes"]["token"] == "[REDACTED]" for e in telemetry.events))
        self.assertEqual(telemetry.calls, [10000])
        self.assertEqual(daemon.status()["dropped_events"], 1)

    def test_bounded_queue_and_invalid_events(self):
        telemetry = FakeTelemetry()
        daemon = Daemon(Config.from_env({"DEVIN_QUEUE_SIZE": "1"}), telemetry=telemetry)
        self.assertTrue(daemon.submit("first"))
        self.assertFalse(daemon.submit("full"))
        self.assertFalse(daemon.submit("big", message="x" * 20000))
        self.assertFalse(daemon.submit("bad", duration_seconds=float("nan")))
        daemon.start()
        daemon.shutdown()
        self.assertEqual(daemon.status()["dropped_events"], 3)

    def test_health(self):
        daemon = Daemon(replace(Config.from_env({}), health_port=0), telemetry=FakeTelemetry())
        server = health_server(daemon)
        thread = threading.Thread(target=server.serve_forever)
        daemon.start()
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{server.server_port}/readyz") as response:
                self.assertTrue(json.load(response)["ready"])
        finally:
            daemon.shutdown()
            server.shutdown()
            server.server_close()
            thread.join()


class HttpExportTests(unittest.TestCase):
    def test_real_exports_and_retry(self):
        requests = []

        class Collector(BaseHTTPRequestHandler):
            def do_POST(self):
                data = self.rfile.read(int(self.headers["Content-Length"]))
                requests.append((self.path, data))
                self.send_response(503 if len(requests) == 1 else 200)
                self.end_headers()

            def log_message(self, format, *args):
                pass

        collector = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
        thread = threading.Thread(target=collector.serve_forever)
        thread.start()
        try:
            config = Config.from_env({"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
                                      "OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{collector.server_port}",
                                      "DEVIN_EXPORT_TIMEOUT_MS": "5000",
                                      "DEVIN_EXPORT_INTERVAL_MS": "60000"})
            daemon = Daemon(config)
            daemon.start()
            self.assertTrue(sample_emit(daemon))
            self.assertTrue(daemon.submit("test", {"api_key": "do-not-export"}, "******"))
            self.assertTrue(daemon.shutdown())
            paths = [path for path, _ in requests]
            self.assertGreaterEqual(len(requests), 4)
            self.assertIn("/v1/traces", paths)
            self.assertIn("/v1/metrics", paths)
            self.assertIn("/v1/logs", paths)
            for path, body in requests:
                self.assertNotIn(b"do-not-export", body)
                if path == "/v1/traces":
                    ExportTraceServiceRequest.FromString(body)
                if path == "/v1/logs":
                    ExportLogsServiceRequest.FromString(body)
            self.assertGreaterEqual(daemon.status()["exported_batches"], 3)
        finally:
            collector.shutdown()
            collector.server_close()
            thread.join()


if __name__ == "__main__":
    unittest.main()
