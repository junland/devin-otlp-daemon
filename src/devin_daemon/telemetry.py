import json
import logging
import socket
from threading import Lock

from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.metrics.view import View
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from . import __version__


class Stats:
    def __init__(self):
        self.lock = Lock()
        self.exported_batches = 0
        self.failed_batches = 0
        self.dropped_events = 0

    def add(self, name):
        with self.lock:
            setattr(self, name, getattr(self, name) + 1)

    def snapshot(self):
        with self.lock:
            return {"exported_batches": self.exported_batches,
                    "failed_batches": self.failed_batches,
                    "dropped_events": self.dropped_events}


def _count_exports(exporter, stats):
    export = exporter.export

    def counted(*args, **kwargs):
        try:
            result = export(*args, **kwargs)
        except Exception:
            stats.add("failed_batches")
            raise
        stats.add("exported_batches" if result.name == "SUCCESS" else "failed_batches")
        return result

    exporter.export = counted
    return exporter


class Telemetry:
    def __init__(self, config, stats):
        if config.protocol == "grpc":
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
            from opentelemetry.exporter.otlp.proto.grpc.metric_exporter import OTLPMetricExporter
            from opentelemetry.exporter.otlp.proto.grpc.log_exporter import OTLPLogExporter
        else:
            from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
            from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
            from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter

        def exporter(cls, signal):
            endpoint = config.endpoint if config.protocol == "grpc" else f"{config.endpoint}/v1/{signal}"
            return _count_exports(cls(endpoint=endpoint, timeout=config.timeout_ms / 1000), stats)

        resource = Resource.create({"service.name": "devin-daemon", "service.version": __version__,
                                    "host.name": socket.gethostname(), "deployment.environment": config.environment})
        self.traces = TracerProvider(resource=resource, shutdown_on_exit=False)
        self.traces.add_span_processor(BatchSpanProcessor(
            exporter(OTLPSpanExporter, "traces"), max_queue_size=config.batch_queue_size,
            max_export_batch_size=config.batch_size, schedule_delay_millis=config.interval_ms,
            export_timeout_millis=config.timeout_ms))
        reader = PeriodicExportingMetricReader(exporter(OTLPMetricExporter, "metrics"),
                                               export_interval_millis=config.interval_ms,
                                               export_timeout_millis=config.timeout_ms)
        self.metrics = MeterProvider(resource=resource, metric_readers=[reader], shutdown_on_exit=False,
                                     views=[View(instrument_name="*", aggregation_cardinality_limit=2000)])
        self.logs = LoggerProvider(resource=resource, shutdown_on_exit=False)
        self.logs.add_log_record_processor(BatchLogRecordProcessor(
            exporter(OTLPLogExporter, "logs"), max_queue_size=config.batch_queue_size,
            max_export_batch_size=config.batch_size, schedule_delay_millis=config.interval_ms,
            export_timeout_millis=config.timeout_ms))
        self.tracer = self.traces.get_tracer("devin-daemon")
        self.logger = self.logs.get_logger("devin-daemon")
        meter = self.metrics.get_meter("devin-daemon")
        self.event_count = meter.create_counter("devin.session.events", description="Processed session events")
        self.duration = meter.create_histogram("devin.session.duration", unit="s", description="Session event duration")

    def emit(self, event):
        attributes = {}
        for key, value in event["attributes"].items():
            if value is None:
                continue
            if isinstance(value, (dict, list)):
                value = json.dumps(value, separators=(",", ":"), ensure_ascii=True)
            attributes[key] = value
        with self.tracer.start_as_current_span(event["name"], attributes=attributes):
            self.event_count.add(1, {"event.name": event["name"]})
            if event["duration_seconds"] is not None:
                self.duration.record(event["duration_seconds"], {"event.name": event["name"]})
            self.logger.emit(body=event["message"], attributes=attributes)

    def shutdown(self, timeout_ms):
        results = []
        for provider in (self.traces, self.logs, self.metrics):
            try:
                results.append(provider.force_flush(timeout_millis=timeout_ms))
            except Exception:
                results.append(False)
                logging.getLogger("devin_daemon").error("telemetry flush failed")
            try:
                provider.shutdown()
            except Exception:
                results.append(False)
                logging.getLogger("devin_daemon").error("telemetry shutdown failed")
        return all(results)
