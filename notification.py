import pika
import json

from pika.adapters.blocking_connection import BlockingChannel
from pika.spec import Basic

def callback(ch: BlockingChannel, method: Basic.Deliver, properties: pika.BasicProperties, body: bytes):
    result = json.loads(body)
    print(f"[Notiflication Service] Sending notiflication: {result}")
    ch.basic_ack(delivery_tag=method.delivery_tag)

def main():
    credentials = pika.PlainCredentials("user", "pass")
    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672, "/", credentials))
    channel = connection.channel()
    channel.queue_declare(queue="payments_queue", durable=True)

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue="payments_queue", on_message_callback=callback)
    print("[Notiflication Service] Waiting for payment results...")
    channel.start_consuming()

if __name__ == "__main__":
    main()