import os
import time
import json
import uuid
import pika

from structured_logging import setup_logging, ContextLogger

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
LOGSTASH_HOST = os.getenv("LOGSTASH_HOST", "localhost")

logger = setup_logging("consumer", logstash_host=LOGSTASH_HOST)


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


def _trace_id_from_message(properties, data):
    headers = properties.headers or {}
    return (
        headers.get("X-Trace-ID")
        or data.get("trace_id")
        or str(uuid.uuid4())
    )


def callback(ch, method, properties, body):
    start_time = time.perf_counter()
    data = {}
    context_logger = ContextLogger(logger, {"service": "consumer"})

    try:
        data = json.loads(body)
        status = data.get("status", "INFO")
        message_id = data.get("message_id")
        trace_id = _trace_id_from_message(properties, data)
        request_id = str(uuid.uuid4())

        context_logger = ContextLogger(
            logger,
            {
                "service": "consumer",
                "trace_id": trace_id,
                "request_id": request_id,
                "message_id": message_id,
            },
        )
        context_logger.info(
            "Incoming message",
            extra={"event": "message_received", "status": status},
        )

        if status == "ERROR":
            raise ValueError("Simulated processing failure")

        context_logger.info(
            "Heartbeat processed",
            extra={"event": "heartbeat_processed", "status": status},
        )
    except Exception:
        context_logger.error(
            "Heartbeat processing failed",
            extra={
                "event": "heartbeat_failed",
                "status": data.get("status") if data else None,
            },
            exc_info=True,
        )
    finally:
        duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
        context_logger.info(
            "Message handling finished",
            extra={
                "event": "message_finished",
                "duration_ms": duration_ms,
                "status": data.get("status") if data else None,
            },
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)


def main():
    connection = get_connection()
    channel = connection.channel()
    channel.queue_declare(queue="heartbeat_queue", durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="heartbeat_queue", on_message_callback=callback)

    logger.info("Consumer started", extra={"event": "consumer_started"})
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Stopping consumer", extra={"event": "consumer_stopping"})
        channel.stop_consuming()
    connection.close()


if __name__ == "__main__":
    time.sleep(5)
    main()
