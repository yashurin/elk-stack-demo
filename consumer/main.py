import pika
import time
import json
import os
import logging
import logstash
import sys

RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'localhost')
LOGSTASH_HOST = os.getenv('LOGSTASH_HOST', 'localhost')

logger = logging.getLogger('python-logstash-logger')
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
            logger.info(f"Waiting for RabbitMQ at {RABBITMQ_HOST}...")
            time.sleep(2)

def callback(ch, method, properties, body):
    try:
        data = json.loads(body)
        status = data.get("status", "INFO")
        
        if status == "ERROR":
            try:
                raise ValueError(f"Simulated error for message {data.get('message_id', 'unknown')}")
            except ValueError as e:
                logger.error(f"RECEIVER_LOG: Encountered simulated error", exc_info=True, extra={"rabbitmq_data": data, "service": "consumer"})
        else:
            logger.info(f"RECEIVER_LOG: Received heartbeat message", extra={"rabbitmq_data": data, "service": "consumer"})
    except Exception as e:
        logger.error(f"RECEIVER_LOG: Error parsing message: {e}")
    # manual acknowledge
    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    connection = get_connection()
    channel = connection.channel()
    channel.queue_declare(queue='heartbeat_queue', durable=True)
    channel.basic_qos(prefetch_count=1)
    
    channel.basic_consume(queue='heartbeat_queue', on_message_callback=callback)

    logger.info("Consumer started. Waiting for messages...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        logger.info("Stopping consumer...")
        channel.stop_consuming()
    connection.close()

if __name__ == '__main__':
    time.sleep(5)
    main()
