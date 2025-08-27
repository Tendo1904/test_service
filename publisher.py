import pika
import json

def publish_order(order_id: int, amount: float):
    credentials = pika.PlainCredentials("user", "pass")

    connection = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672, "/", credentials))
    channel = connection.channel()
    channel.queue_declare(queue="orders_queue", durable=True)

    order = {"order_id": order_id, "amount": amount}
    channel.basic_publish(
        exchange="",
        routing_key="orders_queue",
        body=json.dumps(order),
        properties=pika.BasicProperties(delivery_mode=2),
    )
    print(f"[Order Service] Published order: {order}")
    connection.close()

if __name__=="__main__":
    publish_order(12, 100.0)
    publish_order(13, 250.5)