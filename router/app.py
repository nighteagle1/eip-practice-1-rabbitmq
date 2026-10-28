import json
import logging
import os
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
WORK_ITEMS_QUEUE = os.getenv("WORK_ITEMS_QUEUE", "work-items")
INVALID_QUEUE = os.getenv("INVALID_QUEUE", "invalid-work-items")
DEAD_LETTER_EXCHANGE = os.getenv("DEAD_LETTER_EXCHANGE", "dead-letter")
DEAD_LETTER_QUEUE = os.getenv("DEAD_LETTER_QUEUE", "dead-letters")

# Таблица маршрутизации: вид работ -> очередь исполнителя.
ROUTES = {
    "drilling": "drilling-requests",
    "electrical": "electrical-requests",
    "logistics": "logistics-requests",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [МАРШРУТИЗАТОР] %(message)s")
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


def declare_topology(channel) -> None:
    channel.exchange_declare(exchange=DEAD_LETTER_EXCHANGE, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=DEAD_LETTER_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_LETTER_QUEUE, exchange=DEAD_LETTER_EXCHANGE)
    channel.queue_declare(queue=WORK_ITEMS_QUEUE, durable=True)
    channel.queue_declare(queue=INVALID_QUEUE, durable=True)
    # Аргументы должны совпадать с объявлением в estimator, иначе брокер вернёт ошибку.
    for queue in ROUTES.values():
        channel.queue_declare(
            queue=queue,
            durable=True,
            arguments={"x-dead-letter-exchange": DEAD_LETTER_EXCHANGE},
        )


def on_item(channel, method, properties, body) -> None:
    item = json.loads(body)
    queue = ROUTES.get(item.get("work_type"), INVALID_QUEUE)
    # Свойства (correlation_id, номер части) передаём дальше без изменений.
    channel.basic_publish(exchange="", routing_key=queue, body=body, properties=properties)
    channel.basic_ack(delivery_tag=method.delivery_tag)
    if queue == INVALID_QUEUE:
        log.warning(
            "Заявка №%d, часть %d/%d: неизвестный вид работ '%s' -> %s",
            item["number"], item["part"], item["total"], item.get("work_type"), queue,
        )
    else:
        log.info(
            "Заявка №%d, часть %d/%d: %s -> %s",
            item["number"], item["part"], item["total"], item["work_type"], queue,
        )


def main() -> None:
    connection = connect()
    channel = connection.channel()
    declare_topology(channel)
    channel.confirm_delivery()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=WORK_ITEMS_QUEUE, on_message_callback=on_item, auto_ack=False)
    log.info("Маршрутизирую позиции из '%s' по видам работ.", WORK_ITEMS_QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
