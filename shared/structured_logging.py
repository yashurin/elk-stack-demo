"""Structured JSON logging for the ELK microservices demo.

Patterns follow the OTUS/Habr guide on structured logs (JSON formatter,
LoggerAdapter context, structured exceptions, duration_ms). Extra fields
are first-class JSON keys so Kibana can filter and aggregate them.
"""

import json
import logging
import socket
import sys
import threading
import traceback
from datetime import datetime, timezone

# LogRecord attributes that must not be copied into the JSON payload as extras.
_RESERVED_RECORD_ATTRS = {
    "name",
    "msg",
    "args",
    "created",
    "filename",
    "funcName",
    "levelname",
    "levelno",
    "lineno",
    "module",
    "msecs",
    "pathname",
    "process",
    "processName",
    "relativeCreated",
    "stack_info",
    "exc_info",
    "exc_text",
    "thread",
    "threadName",
    "message",
    "asctime",
    "taskName",
}


def _utc_timestamp():
    ts = datetime.now(timezone.utc).isoformat(timespec="microseconds")
    if ts.endswith("+00:00"):
        ts = ts[:-6] + "Z"
    return ts


class StructuredJsonFormatter(logging.Formatter):
    """JSON formatter: one object per event, typed extra fields, structured stack."""

    def format(self, record):
        log_entry = {
            "timestamp": _utc_timestamp(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "location": f"{record.module}:{record.lineno}",
            "function": record.funcName,
            "pid": record.process,
            "thread": record.threadName,
        }

        extra = getattr(record, "extra", None)
        if isinstance(extra, dict):
            log_entry.update(extra)

        for key, value in record.__dict__.items():
            if key in _RESERVED_RECORD_ATTRS or key == "extra" or key.startswith("_"):
                continue
            if key not in log_entry:
                log_entry[key] = value

        if record.exc_info:
            exc_type, exc_value, exc_tb = record.exc_info
            stack_summary = traceback.extract_tb(exc_tb)
            log_entry["exception"] = {
                "type": exc_type.__name__ if exc_type else None,
                "message": str(exc_value),
                "stack": [
                    {
                        "file": frame.filename,
                        "line": frame.lineno,
                        "function": frame.name,
                        "code": frame.line,
                    }
                    for frame in stack_summary[-5:]
                ],
            }

        return json.dumps(log_entry, ensure_ascii=False, default=str)


class ContextLogger(logging.LoggerAdapter):
    """LoggerAdapter that always injects a base context into extra."""

    def process(self, msg, kwargs):
        context = dict(self.extra) if self.extra else {}
        if "extra" in kwargs and kwargs["extra"]:
            context.update(kwargs["extra"])
        kwargs["extra"] = context
        return msg, kwargs


class JsonTcpHandler(logging.Handler):
    """Sends one JSON object per line over TCP (Logstash json_lines codec)."""

    def __init__(self, host, port, timeout=5.0):
        super().__init__()
        self.host = host
        self.port = port
        self.timeout = timeout
        self.sock = None
        self._lock = threading.RLock()

    def emit(self, record):
        try:
            payload = self.format(record).encode("utf-8") + b"\n"
            with self._lock:
                self._send(payload)
        except Exception:
            self.handleError(record)

    def _send(self, payload):
        if self.sock is None:
            self._connect()
        try:
            self.sock.sendall(payload)
        except OSError:
            self._close()
            self._connect()
            self.sock.sendall(payload)

    def _connect(self):
        sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        sock.settimeout(self.timeout)
        self.sock = sock

    def _close(self):
        if self.sock is not None:
            try:
                self.sock.close()
            except OSError:
                pass
            self.sock = None

    def close(self):
        with self._lock:
            self._close()
        super().close()


class ServiceContextFilter(logging.Filter):
    """Guarantees every record has a service field."""

    def __init__(self, service):
        super().__init__()
        self.service = service

    def filter(self, record):
        if not getattr(record, "service", None):
            record.service = self.service
        return True


def setup_logging(service, logstash_host=None, logstash_port=5044, level=logging.INFO):
    """Configure JSON console (and optional Logstash TCP) logging."""
    formatter = StructuredJsonFormatter()
    service_filter = ServiceContextFilter(service)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    console_handler.addFilter(service_filter)

    handlers = [console_handler]

    if logstash_host:
        tcp_handler = JsonTcpHandler(logstash_host, logstash_port)
        tcp_handler.setFormatter(formatter)
        tcp_handler.addFilter(service_filter)
        handlers.append(tcp_handler)

    root = logging.getLogger()
    root.handlers.clear()
    root.setLevel(level)
    for handler in handlers:
        handler.setLevel(level)
        root.addHandler(handler)

    logging.getLogger("pika").setLevel(logging.WARNING)

    return logging.getLogger(service)
