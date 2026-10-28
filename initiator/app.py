import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
REQUESTS_QUEUE = os.getenv("REQUESTS_QUEUE", "well-repair-requests")
REPLY_QUEUE = os.getenv("REPLY_QUEUE", "initiator-replies")
INTERVAL_MIN = float(os.getenv("INTERVAL_MIN", "6"))
INTERVAL_MAX = float(os.getenv("INTERVAL_MAX", "10"))
# Доли «плохих» заявок — чтобы было видно Invalid Message Channel и Dead Letter Channel.
UNKNOWN_WORK_RATE = float(os.getenv("UNKNOWN_WORK_RATE", "0.15"))
BROKEN_PARAMS_RATE = float(os.getenv("BROKEN_PARAMS_RATE", "0.15"))

WELLS = [f"Скв-{n}" for n in (101, 102, 117, 203, 245, 310, 342, 408)]
OPERATORS = ["Оператор Иванов", "Оператор Петрова", "Оператор Сидоров"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ИНИЦИАТОР] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger(__name__)

# Заявки, на которые ещё не пришла смета: correlation_id -> заявка.
pending: dict[str, dict] = {}


def connect() -> pika.BlockingConnection:
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            log.info("RabbitMQ недоступен, повтор через 3 с...")
            time.sleep(3)


def make_drilling() -> dict:
    return {
        "work_type": "drilling",
        "description": "Зарезка бокового ствола",
        "depth_m": random.randint(150, 600),
    }


def make_electrical() -> dict:
    return {
        "work_type": "electrical",
        "description": "Замена кабельной линии и станции управления ЭЦН",
        "power_kw": random.randint(45, 250),
    }


def make_logistics() -> dict:
    return {
        "work_type": "logistics",
        "description": "Доставка оборудования и бригады на куст",
        "cargo_t": random.randint(5, 40),
        "distance_km": random.randint(20, 300),
    }


MAKERS = [make_drilling, make_electrical, make_logistics]


def make_request(number: int) -> dict:
    items = [make() for make in random.sample(MAKERS, k=random.randint(2, 3))]
    if random.random() < UNKNOWN_WORK_RATE:
        # Вида работ «cementing» нет ни у одного исполнителя — маршрутизатор
        # отправит эту позицию в канал недопустимых сообщений.
        items.append({"work_type": "cementing", "description": "Цементирование эксплуатационной колонны"})
    if random.random() < BROKEN_PARAMS_RATE:
        # Исполнитель не сможет посчитать позицию и отклонит её в Dead Letter Channel.
        broken = random.choice([i for i in items if i["work_type"] != "cementing"])
        key = next(k for k in broken if k not in ("work_type", "description"))
        broken[key] = -broken[key]
    return {
        "request_id": str(uuid.uuid4()),
        "number": number,
        "well_id": random.choice(WELLS),
        "operator": random.choice(OPERATORS),
        "items": items,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


def money(value: float) -> str:
    return f"{value:,.0f}".replace(",", " ") + " руб."


def send_request(channel, number: int) -> None:
    request = make_request(number)
    pending[request["request_id"]] = request
    log.info(
        "Заявка №%d: %s, работ %d: %s",
        number, request["well_id"], len(request["items"]),
        ", ".join(i["work_type"] for i in request["items"]),
    )
    channel.basic_publish(
        exchange="",
        routing_key=REQUESTS_QUEUE,
        body=json.dumps(request, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=request["request_id"],
            # Correlation Identifier: по нему инициатор узнает свою смету.
            correlation_id=request["request_id"],
            # Return Address: куда агрегатор должен прислать сводную смету.
            reply_to=REPLY_QUEUE,
        ),
    )


def on_reply(channel, method, properties, body) -> None:
    summary = json.loads(body)
    request = pending.pop(properties.correlation_id, None)
    if request is None:
        log.warning("Смета с неизвестным correlation_id %s — пропускаем.", properties.correlation_id)
        channel.basic_ack(delivery_tag=method.delivery_tag)
        return

    status = "полная" if summary["status"] == "complete" else "НЕПОЛНАЯ"
    lines = [
        f"Смета по заявке №{request['number']} ({summary['well_id']}) [{status}]: "
        f"итого {money(summary['total_cost_rub'])}, срок {summary['duration_days']} сут."
    ]
    for item in summary["items"]:
        lines.append(
            f"    + {item['work_title']}: {item['description']} — {money(item['cost_rub'])}, "
            f"{item['duration_days']} сут. ({item['contractor']})"
        )
    for item in summary["missing"]:
        lines.append(f"    - нет расчёта: {item['work_type']} — {item['description']}")
    log.info("\n".join(lines))
    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.queue_declare(queue=REQUESTS_QUEUE, durable=True)
    channel.queue_declare(queue=REPLY_QUEUE, durable=True)
    channel.confirm_delivery()

    number = 1

    def tick() -> None:
        nonlocal number
        send_request(channel, number)
        number += 1
        connection.call_later(random.uniform(INTERVAL_MIN, INTERVAL_MAX), tick)

    connection.call_later(1, tick)
    channel.basic_consume(queue=REPLY_QUEUE, on_message_callback=on_reply, auto_ack=False)
    log.info("Отправляю заявки в '%s', сметы жду в '%s'.", REQUESTS_QUEUE, REPLY_QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
