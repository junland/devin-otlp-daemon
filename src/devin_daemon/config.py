import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


def _positive(env, name, default):
    try:
        value = int(env.get(name, default))
        if value <= 0:
            raise ValueError
        return value
    except ValueError:
        raise ValueError(f"{name} must be a positive integer") from None


@dataclass(frozen=True)
class Config:
    protocol: str
    endpoint: str
    environment: str
    log_level: str
    queue_size: int
    batch_size: int
    batch_queue_size: int
    interval_ms: int
    timeout_ms: int
    health_host: str
    health_port: int

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        protocol = env.get("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc")
        if protocol not in ("grpc", "http/protobuf"):
            raise ValueError("OTEL_EXPORTER_OTLP_PROTOCOL must be grpc or http/protobuf")
        endpoint = env.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317" if protocol == "grpc" else "http://localhost:4318")
        try:
            parsed = urlsplit(endpoint)
            valid_endpoint = parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None and parsed.password is None and not parsed.query and not parsed.fragment and parsed.port != 0
        except ValueError:
            valid_endpoint = False
        if not valid_endpoint:
            raise ValueError("OTEL_EXPORTER_OTLP_ENDPOINT must be an http(s) URL without credentials, query, or fragment")
        if protocol == "grpc" and parsed.path not in ("", "/"):
            raise ValueError("gRPC endpoint must not contain a path")
        level = env.get("LOG_LEVEL", "INFO").upper()
        if level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError("LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR, or CRITICAL")
        environment = env.get("ENV", "development").strip()
        if not environment:
            raise ValueError("ENV must not be empty")
        queue_size = _positive(env, "DEVIN_QUEUE_SIZE", 1024)
        batch_queue = _positive(env, "DEVIN_BATCH_QUEUE_SIZE", 2048)
        batch_size = _positive(env, "DEVIN_BATCH_SIZE", 512)
        if batch_size > batch_queue:
            raise ValueError("DEVIN_BATCH_SIZE must not exceed DEVIN_BATCH_QUEUE_SIZE")
        port = _positive(env, "DEVIN_HEALTH_PORT", 8080)
        if port > 65535:
            raise ValueError("DEVIN_HEALTH_PORT must be between 1 and 65535")
        for name in ("OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_KEY"):
            if env.get(name) and (not Path(env[name]).is_file() or not os.access(env[name], os.R_OK)):
                raise ValueError(f"{name} must point to a readable file")
        if bool(env.get("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE")) != bool(env.get("OTEL_EXPORTER_OTLP_CLIENT_KEY")):
            raise ValueError("OTLP client certificate and key must be configured together")
        if parsed.scheme != "https" and any(env.get(n) for n in ("OTEL_EXPORTER_OTLP_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "OTEL_EXPORTER_OTLP_CLIENT_KEY")):
            raise ValueError("OTLP TLS certificates require an https endpoint")
        headers = env.get("OTEL_EXPORTER_OTLP_HEADERS", "")
        if headers:
            for item in headers.split(","):
                name, separator, value = item.partition("=")
                if (not separator or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", name.strip())
                        or re.search(r"[\x00-\x1f\x7f]", value)
                        or re.search(r"%(?![0-9A-Fa-f]{2})", value)):
                    raise ValueError("OTEL_EXPORTER_OTLP_HEADERS must be comma-separated key=value pairs")
        return cls(protocol, endpoint.rstrip("/"), environment, level, queue_size, batch_size, batch_queue,
                   _positive(env, "DEVIN_EXPORT_INTERVAL_MS", 5000),
                   _positive(env, "DEVIN_EXPORT_TIMEOUT_MS", 10000),
                   env.get("DEVIN_HEALTH_HOST", "127.0.0.1"), port)
