import json
import logging
import os
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
EXCHANGE = os.getenv("EXCHANGE", "oil-price")
DEPARTMENT = os.getenv("DEPARTMENT", "accounting")

DEPARTMENTS = {
    "accounting": ("БУХГАЛТЕРИЯ", "Пересчитываем стоимость отгрузок по цене {price:.2f} USD"),
    "oil-depot": ("НЕФТЕБАЗА", "Обновляем отпускную цену на резервуарный парк: {price:.2f} USD"),
    "analytics": ("АНАЛИТИКА", "Добавляем точку в ряд котировок: {price:.2f} USD ({change:+.2f})"),
}
TITLE, ACTION = DEPARTMENTS.get(DEPARTMENT, (DEPARTMENT.upper(), "Получена цена {price:.2f} USD"))
QUEUE = f"oil-price.{DEPARTMENT}"

logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{TITLE}] %(message)s")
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


def on_price(channel, method, properties, body) -> None:
    update = json.loads(body)
    log.info(ACTION.format(**update))
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.exchange_declare(exchange=EXCHANGE, exchange_type="fanout", durable=True)
    # Именованная durable-очередь отдела: если отдел временно отключится,
    # обновления цены будут ждать его в очереди, а не потеряются.
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.queue_bind(queue=QUEUE, exchange=EXCHANGE)
    channel.basic_consume(queue=QUEUE, on_message_callback=on_price, auto_ack=False)
    log.info("Подписаны на '%s' через очередь '%s'.", EXCHANGE, QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
