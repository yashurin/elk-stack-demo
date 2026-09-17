import os
import sys
import time
import json
import uuid
import random
import pika
from datetime import datetime, timezone

from structured_logging import setup_logging, ContextLogger

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
LOGSTASH_HOST = os.getenv("LOGSTASH_HOST", "localhost")

logger = setup_logging("producer", logstash_host=LOGSTASH_HOST)


def get_connection():
    while True:
        try:
            return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
        except pika.exceptions.AMQPConnectionError:
            logger.info(
                "Waiting for RabbitMQ",
                extra={"event": "broker_wait", "broker_host": RABBITMQ_HOST},
            )
            time.sleep(2)


def main():
    connection = get_connection()
    channel = connection.channel()
    channel.queue_declare(queue="heartbeat_queue", durable=True)

    logger.info("Producer started", extra={"event": "producer_started"})

    while True:
        trace_id = str(uuid.uuid4())
        message_id = str(uuid.uuid4())
        status = random.choice(["INFO", "WARN", "ERROR"])
        context_logger = ContextLogger(
            logger,
            {
                "service": "producer",
                "trace_id": trace_id,
                "message_id": message_id,
            },
        )

        message = {
            "service": "producer",
            "event": "heartbeat",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": status,
            "message_id": message_id,
            "trace_id": trace_id,
        }

        start_time = time.perf_counter()
        try:
            channel.basic_publish(
                exchange="",
                routing_key="heartbeat_queue",
                body=json.dumps(message),
                properties=pika.BasicProperties(
                    delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE,
                    headers={"X-Trace-ID": trace_id, "X-Message-ID": message_id},
                ),
            )
            duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
            log_method = context_logger.warning if status == "WARN" else context_logger.info
            log_method(
                "Heartbeat published",
                extra={
                    "event": "heartbeat_published",
                    "status": status,
                    "duration_ms": duration_ms,
                },
            )
        except Exception:
            duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
            context_logger.error(
                "Failed to publish heartbeat",
                extra={"event": "heartbeat_publish_failed", "duration_ms": duration_ms},
                exc_info=True,
            )
            sys.exit(1)
        time.sleep(5)


if __name__ == "__main__":
    time.sleep(5)
    main()
