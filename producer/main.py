import pika
import time
import json
import os
import sys
import uuid
import random
import logging
import logstash
from datetime import datetime, timezone

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
LOGSTASH_HOST = os.getenv('LOGSTASH_HOST', 'localhost')

logger = logging.getLogger('producer-logstash-logger')
logger.setLevel(logging.INFO)

# Also log to console
console_handler = logging.StreamHandler(sys.stdout)
console_handler.setLevel(logging.INFO)
logger.addHandler(console_handler)

# Logstash handler
try:
    logger.addHandler(logstash.TCPLogstashHandler(LOGSTASH_HOST, 5044, version=1))
except Exception as e:
    logger.error(f"Failed to initialize logstash handler: {e}")

def get_connection():
    while True:
        try:
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
            return connection
        except pika.exceptions.AMQPConnectionError:
            logger.info(f"SENDER_LOG: Waiting for RabbitMQ at {RABBITMQ_HOST}...")
            time.sleep(2)

def main():
    connection = get_connection()
    channel = connection.channel()
    channel.queue_declare(queue='heartbeat_queue', durable=True)

    logger.info("SENDER_LOG: Producer started. Sending heartbeats...")

    while True:
        message = {
            "service": "producer",
            "message": "heartbeat",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "status": random.choice(["INFO", "WARN", "ERROR"]),
            "message_id": str(uuid.uuid4())
        }
        try:
            channel.basic_publish(
                exchange='',
                routing_key='heartbeat_queue',
                body=json.dumps(message),
                properties=pika.BasicProperties(
                    delivery_mode=pika.spec.PERSISTENT_DELIVERY_MODE
                )
            )
            logger.info(f"SENDER_LOG: Sent heartbeat message", extra={"rabbitmq_data": message, "service": "producer"})
        except Exception as e:
            logger.error(f"SENDER_LOG: Failed to publish message: {e}")
            sys.exit(1)
        time.sleep(5)

if __name__ == '__main__':
    time.sleep(5)
    main()
