import json
import logging
import os
import time

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
REQUESTS_QUEUE = os.getenv("REQUESTS_QUEUE", "well-repair-requests")
WORK_ITEMS_QUEUE = os.getenv("WORK_ITEMS_QUEUE", "work-items")
ESTIMATES_QUEUE = os.getenv("ESTIMATES_QUEUE", "estimates")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [РАЗДЕЛИТЕЛЬ] %(message)s")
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


def publish(channel, queue: str, message: dict, properties: pika.BasicProperties) -> None:
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(message, ensure_ascii=False).encode("utf-8"),
        properties=properties,
    )


def on_request(channel, method, properties, body) -> None:
    request = json.loads(body)
    correlation_id = properties.correlation_id or request["request_id"]
    items = request["items"]
    total = len(items)
    parts = [
        {"part": n, "work_type": item["work_type"], "description": item["description"]}
        for n, item in enumerate(items, start=1)
    ]
    log.info(
        "Заявка №%d (%s) разделена: %s",
        request["number"], request["well_id"],
        ", ".join(f"{p['part']}/{total} {p['work_type']}" for p in parts),
    )

    # Сначала сообщаем агрегатору, сколько расчётов ждать и куда вернуть смету.
    # Публикация с подтверждением, поэтому это сообщение окажется в очереди
    # агрегатора раньше любого расчёта по этой заявке.
    publish(
        channel,
        ESTIMATES_QUEUE,
        {
            "request_id": request["request_id"],
            "number": request["number"],
            "well_id": request["well_id"],
            "total": total,
            "parts": parts,
        },
        pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            type="aggregation-start",
            correlation_id=correlation_id,
            reply_to=properties.reply_to,
        ),
    )

    for part, item in zip(parts, items):
        work_item = {
            "request_id": request["request_id"],
            "number": request["number"],
            "well_id": request["well_id"],
            "part": part["part"],
            "total": total,
            **item,
        }
        publish(
            channel,
            WORK_ITEMS_QUEUE,
            work_item,
            pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                correlation_id=correlation_id,
                headers={"part": part["part"], "total": total},
            ),
        )

    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    for queue in (REQUESTS_QUEUE, WORK_ITEMS_QUEUE, ESTIMATES_QUEUE):
        channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=REQUESTS_QUEUE, on_message_callback=on_request, auto_ack=False)
    log.info("Жду комплексные заявки из '%s'.", REQUESTS_QUEUE)
    channel.start_consuming()


if __name__ == "__main__":
    main()
