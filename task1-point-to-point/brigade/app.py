import json
import logging
import os
import random
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
QUEUE = os.getenv("QUEUE", "repair-requests")
BRIGADE_NAME = os.getenv("BRIGADE_NAME", "Бригада")
WORK_MIN = float(os.getenv("WORK_MIN", "3"))
WORK_MAX = float(os.getenv("WORK_MAX", "7"))

logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{BRIGADE_NAME}] %(message)s")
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


def on_request(channel, method, properties, body) -> None:
    request = json.loads(body)
    log.info(
        "Приняла заявку №%d: %s — %s. Выезжаем.",
        request["number"], request["well_id"], request["work_type"],
    )
    channel.connection.sleep(random.uniform(WORK_MIN, WORK_MAX))
    # ack только после выполнения: если бригада упадёт посреди работы,
    # брокер вернёт заявку в очередь и её возьмёт другая бригада.
    channel.basic_ack(delivery_tag=method.delivery_tag)
    log.info("Заявка №%d по %s выполнена.", request["number"], request["well_id"])


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE, on_message_callback=on_request, auto_ack=False)
    log.info("На смене, ждём заявки из очереди '%s'.", QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
