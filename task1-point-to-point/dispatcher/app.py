import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
QUEUE = os.getenv("QUEUE", "repair-requests")
INTERVAL_MIN = float(os.getenv("INTERVAL_MIN", "1"))
INTERVAL_MAX = float(os.getenv("INTERVAL_MAX", "3"))

WELLS = [f"Скв-{n}" for n in (101, 102, 117, 203, 245, 310, 342, 408)]
WORK_TYPES = [
    "Замена ЭЦН",
    "Промывка забоя",
    "Ремонт устьевой арматуры",
    "Глушение скважины",
    "Замена НКТ",
    "Плановое ТО",
]
OPERATORS = ["Оператор Иванов", "Оператор Петрова", "Оператор Сидоров"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ДИСПЕТЧЕР] %(message)s")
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


def make_request(number: int) -> dict:
    return {
        "request_id": str(uuid.uuid4()),
        "number": number,
        "well_id": random.choice(WELLS),
        "work_type": random.choice(WORK_TYPES),
        "operator": random.choice(OPERATORS),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> None:
    connection = connect()
    channel = connection.channel()
    # Очередь durable — переживает перезапуск брокера.
    channel.queue_declare(queue=QUEUE, durable=True)
    # Подтверждения от брокера: заявка точно легла в очередь.
    channel.confirm_delivery()

    number = 1
    while True:
        request = make_request(number)
        channel.basic_publish(
            exchange="",  # default exchange: маршрутизация прямо в очередь по имени
            routing_key=QUEUE,
            body=json.dumps(request, ensure_ascii=False).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=request["request_id"],
            ),
        )
        log.info(
            "Заявка №%d отправлена: %s — %s (%s)",
            number, request["well_id"], request["work_type"], request["operator"],
        )
        number += 1
        connection.sleep(random.uniform(INTERVAL_MIN, INTERVAL_MAX))


if __name__ == "__main__":
    main()
