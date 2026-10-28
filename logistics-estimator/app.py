import json
import logging
import math
import os
import random
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
WORK_TYPE = "logistics"
WORK_TITLE = "Логистика"
QUEUE = os.getenv("QUEUE", f"{WORK_TYPE}-requests")
ESTIMATES_QUEUE = os.getenv("ESTIMATES_QUEUE", "estimates")
DEAD_LETTER_EXCHANGE = os.getenv("DEAD_LETTER_EXCHANGE", "dead-letter")
DEAD_LETTER_QUEUE = os.getenv("DEAD_LETTER_QUEUE", "dead-letters")
CONTRACTOR = os.getenv("CONTRACTOR", "Транспортный цех")
WORK_MIN = float(os.getenv("WORK_MIN", "1"))
WORK_MAX = float(os.getenv("WORK_MAX", "4"))

logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{CONTRACTOR}] %(message)s")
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


def positive(item: dict, key: str) -> float:
    value = item[key]
    if not isinstance(value, (int, float)) or value <= 0:
        raise ValueError(f"{key} должно быть > 0, получено {value!r}")
    return value


def calculate(item: dict) -> tuple[float, int]:
    cargo = positive(item, "cargo_t")
    distance = positive(item, "distance_km")
    # Тонно-километры по тарифу; 250 км пробега в сутки + 1 сут. на погрузку.
    return 40_000 + cargo * distance * 95, 1 + math.ceil(distance / 250)


def on_item(channel, method, properties, body) -> None:
    item = json.loads(body)
    try:
        cost, days = calculate(item)
    except (KeyError, TypeError, ValueError) as error:
        # Сообщение не обработать никогда — повтор бессмыслен. requeue=False
        # отправляет его через dead-letter-exchange в очередь «мёртвых» писем.
        log.error(
            "Заявка №%d, часть %d/%d: не могу посчитать (%s) -> Dead Letter Channel",
            item.get("number", 0), item.get("part", 0), item.get("total", 0), error,
        )
        channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        return

    channel.connection.sleep(random.uniform(WORK_MIN, WORK_MAX))
    estimate = {
        "request_id": item["request_id"],
        "part": item["part"],
        "work_type": WORK_TYPE,
        "work_title": WORK_TITLE,
        "description": item["description"],
        "contractor": CONTRACTOR,
        "cost_rub": round(cost),
        "duration_days": days,
    }
    log.info(
        "Заявка №%d, часть %d/%d: %s — %s руб., %d сут.",
        item["number"], item["part"], item["total"], item["description"],
        f"{round(cost):,}".replace(",", " "), days,
    )
    channel.basic_publish(
        exchange="",
        routing_key=ESTIMATES_QUEUE,
        body=json.dumps(estimate, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            type="estimate",
            correlation_id=properties.correlation_id,
        ),
    )
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.exchange_declare(exchange=DEAD_LETTER_EXCHANGE, exchange_type="fanout", durable=True)
    channel.queue_declare(queue=DEAD_LETTER_QUEUE, durable=True)
    channel.queue_bind(queue=DEAD_LETTER_QUEUE, exchange=DEAD_LETTER_EXCHANGE)
    channel.queue_declare(
        queue=QUEUE,
        durable=True,
        arguments={"x-dead-letter-exchange": DEAD_LETTER_EXCHANGE},
    )
    channel.queue_declare(queue=ESTIMATES_QUEUE, durable=True)
    channel.confirm_delivery()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE, on_message_callback=on_item, auto_ack=False)
    log.info("Считаю работы '%s' из очереди '%s'.", WORK_TYPE, QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
