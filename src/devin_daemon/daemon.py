import json
import logging
import math
import queue
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .config import Config
from .redaction import redact
from .telemetry import Stats, Telemetry

LOG = logging.getLogger("devin_daemon")
MAX_EVENT_BYTES = 16384


class Daemon:
    def __init__(self, config, telemetry=None, stats=None):
        self.config = config
        self.stats = stats or Stats()
        self.telemetry = telemetry or Telemetry(config, self.stats)
        self.queue = queue.Queue(maxsize=config.queue_size)
        self.lock = threading.Lock()
        self.accepting = True
        self.stop_event = threading.Event()
        self.worker = threading.Thread(target=self._consume, name="devin-ingestion")

    def start(self):
        self.worker.start()

    def submit(self, name, attributes=None, message="", duration_seconds=None):
        try:
            if not isinstance(name, str) or not name or not isinstance(message, str) or (attributes is not None and not isinstance(attributes, dict)):
                raise ValueError
            if duration_seconds is not None and (isinstance(duration_seconds, bool) or not isinstance(duration_seconds, (int, float)) or not math.isfinite(duration_seconds) or duration_seconds < 0):
                raise ValueError
            event = redact({"name": name, "attributes": attributes or {}, "message": message,
                            "duration_seconds": duration_seconds})
            encoded = json.dumps(event, allow_nan=False, ensure_ascii=True)
            if len(encoded.encode("utf-8")) > MAX_EVENT_BYTES:
                raise ValueError
            event = json.loads(encoded)
        except (ValueError, TypeError, RecursionError, OverflowError):
            self.stats.add("dropped_events")
            return False
        with self.lock:
            if not self.accepting:
                self.stats.add("dropped_events")
                return False
            try:
                self.queue.put_nowait(event)
                return True
            except queue.Full:
                self.stats.add("dropped_events")
                return False

    def _consume(self):
        while not self.stop_event.is_set() or not self.queue.empty():
            try:
                event = self.queue.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                self.telemetry.emit(event)
            except Exception:
                self.stats.add("dropped_events")
                LOG.error("event processing failed")
            finally:
                self.queue.task_done()

    def shutdown(self):
        with self.lock:
            self.accepting = False
            self.stop_event.set()
        self.worker.join()
        return self.telemetry.shutdown(self.config.timeout_ms)

    def status(self):
        with self.lock:
            ready = self.accepting and self.worker.is_alive()
        return {"ready": ready, "queued_events": self.queue.qsize(), **self.stats.snapshot()}


def sample_emit(daemon):
    return daemon.submit("devin.session.sample", {"session.id": "example"}, "Session event received", 1.25)


def health_server(daemon):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in ("/healthz", "/readyz"):
                self.send_error(404)
                return
            status = daemon.status()
            body = json.dumps(status).encode()
            self.send_response(200 if self.path == "/healthz" or status["ready"] else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    return ThreadingHTTPServer((daemon.config.health_host, daemon.config.health_port), Handler)


class JsonFormatter(logging.Formatter):
    def format(self, record):
        return json.dumps({"level": record.levelname, "logger": record.name,
                           "message": redact(record.getMessage())})


def main():
    try:
        config = Config.from_env()
    except ValueError as exc:
        print(json.dumps({"level": "ERROR", "message": str(exc)}), file=sys.stdout)
        return 2
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=config.log_level, handlers=[handler], force=True)
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    daemon = Daemon(config)
    try:
        server = health_server(daemon)
    except OSError:
        LOG.error("could not start health server")
        daemon.telemetry.shutdown(config.timeout_ms)
        return 1
    daemon.start()
    server_thread = threading.Thread(target=server.serve_forever, name="devin-health")
    server_thread.start()
    LOG.info("daemon started")
    try:
        stop.wait()
    finally:
        flushed = daemon.shutdown()
        server.shutdown()
        server.server_close()
        server_thread.join()
    LOG.info("daemon stopped" if flushed else "daemon stopped with flush failures")
    return 0 if flushed else 1


if __name__ == "__main__":
    sys.exit(main())
