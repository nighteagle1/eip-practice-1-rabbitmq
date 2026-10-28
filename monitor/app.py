import json
import logging
import os
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
INVALID_QUEUE = os.getenv("INVALID_QUEUE", "invalid-work-items")
DEAD_LETTER_EXCHANGE = os.getenv("DEAD_LETTER_EXCHANGE", "dead-letter")
DEAD_LETTER_QUEUE = os.getenv("DEAD_LETTER_QUEUE", "dead-letters")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [МОНИТОР] %(message)s")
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


def describe(item: dict) -> str:
    params = {k: v for k, v in item.items() if k not in (
        "request_id", "number", "well_id", "part", "total", "work_type", "description",
    )}
    return (
        f"заявка №{item['number']} ({item['well_id']}), часть {item['part']}/{item['total']}: "
        f"{item['work_type']} — {item['description']} {params or ''}"
    ).rstrip()


def on_invalid(channel, method, properties, body) -> None:
    log.warning("INVALID: %s", describe(json.loads(body)))
    channel.basic_ack(delivery_tag=method.delivery_tag)


def on_dead_letter(channel, method, properties, body) -> None:
    # Брокер добавляет заголовок x-death: из какой очереди и почему сообщение «умерло».
    death = (properties.headers or {}).get("x-death", [{}])[0]
    log.error(
        "DEAD LETTER из '%s' (%s): %s",
        death.get("queue"), death.get("reason"), describe(json.loads(body)),
    )
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.exchange_declare(exchange=DEAD_LETTER_EXCHANGE, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=DEAD_LETTER_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_LETTER_QUEUE, exchange=DEAD_LETTER_EXCHANGE)
    channel.queue_declare(queue=INVALID_QUEUE, durable=True)
    channel.basic_consume(queue=INVALID_QUEUE, on_message_callback=on_invalid, auto_ack=False)
    channel.basic_consume(queue=DEAD_LETTER_QUEUE, on_message_callback=on_dead_letter, auto_ack=False)
    log.info("Слежу за '%s' и '%s'.", INVALID_QUEUE, DEAD_LETTER_QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
