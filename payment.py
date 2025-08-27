import pika
import json
import random
import time

from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: pika.BasicProperties, body: bytes):
    order = json.loads(body)
    print(f"[Payment Service] Processing order {order}")

    time.sleep(2)
    status = random.choice(["success", "failed"])
    result = {"order_id": order["order_id"], "status": status}

    ch.basic_publish(
        exchange="",
        routing_key="payments_queue",
        body=json.dumps(result),
        properties=pika.BasicProperties(delivery_mode=2)
    )

    print(f"[Payment Service] Published payment result: {result}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    credentials = pika.PlainCredentials("user", "pass")
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672, "/", credentials))
    channel = connection.channel()
    channel.queue_declare(queue="orders_queue", durable=True)
    channel.queue_declare(queue="payments_queue", durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="orders_queue", on_message_callback=callback)
    print("[Payment Service] Waiting for orders ...")
    channel.start_consuming()

if __name__ == "__main__":
    main()