import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
EXCHANGE = os.getenv("EXCHANGE", "oil-price")
INTERVAL_MIN = float(os.getenv("INTERVAL_MIN", "2"))
INTERVAL_MAX = float(os.getenv("INTERVAL_MAX", "4"))
START_PRICE = float(os.getenv("START_PRICE", "78.50"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ТРЕЙДИНГ] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger(__name__)


def connect() -> pika.BlockingConnection:
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            log.info("RabbitMQ недоступен, повтор через 3 с...")
            time.sleep(3)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    # fanout игнорирует routing key и рассылает сообщение во все привязанные очереди.
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
    channel.confirm_delivery()

    price = START_PRICE
    while True:
        old_price = price
        price = round(max(1.0, price + random.uniform(-1.5, 1.5)), 2)
        update = {
            "update_id": str(uuid.uuid4()),
            "instrument": "Brent",
            "currency": "USD",
            "old_price": old_price,
            "price": price,
            "change": round(price - old_price, 2),
            "published_at": datetime.now(timezone.utc).isoformat(),
        }
        channel.basic_publish(
            exchange=EXCHANGE,
            routing_key="",
            body=json.dumps(update, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=update["update_id"],
            ),
        )
        log.info("Опубликована цена Brent: %.2f USD (%+.2f)", price, update["change"])
        connection.sleep(random.uniform(INTERVAL_MIN, INTERVAL_MAX))


if __name__ == "__main__":
    main()
