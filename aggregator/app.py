import json
import logging
import os
import time
from datetime import datetime, timezone

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
ESTIMATES_QUEUE = os.getenv("ESTIMATES_QUEUE", "estimates")
# Сколько ждать недостающие расчёты, прежде чем отправить неполную смету.
TIMEOUT = float(os.getenv("AGGREGATION_TIMEOUT", "15"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s [АГРЕГАТОР] %(message)s")
logging.getLogger("pika").setLevel(logging.WARNING)
log = logging.getLogger(__name__)

# Незакрытые агрегаты: correlation_id -> {"start": ..., "estimates": {part: ...}, "deadline": ...}.
sessions: dict[str, dict] = {}
# Недавно закрытые агрегаты — чтобы отличить опоздавший расчёт от чужого.
closed: dict[str, float] = {}


def connect() -> pika.BlockingConnection:
    params = pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=30)
    while True:
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            log.info("RabbitMQ недоступен, повтор через 3 с...")
            time.sleep(3)


def complete_aggregate(channel, correlation_id: str, complete: bool) -> None:
    session = sessions.pop(correlation_id)
    closed[correlation_id] = time.monotonic()
    start = session["start"]
    estimates = [session["estimates"][part] for part in sorted(session["estimates"])]
    missing = [p for p in start["parts"] if p["part"] not in session["estimates"]]
    summary = {
        "request_id": start["request_id"],
        "number": start["number"],
        "well_id": start["well_id"],
        "status": "complete" if complete else "partial",
        "items": estimates,
        "missing": missing,
        "total_cost_rub": sum(e["cost_rub"] for e in estimates),
        # Работы по скважине идут параллельно — общий срок равен самой долгой работе.
        "duration_days": max((e["duration_days"] for e in estimates), default=0),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    # Return Address: отвечаем туда, куда попросил инициатор.
    channel.basic_publish(
        exchange="",
        routing_key=session["reply_to"],
        body=json.dumps(summary, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            correlation_id=correlation_id,
        ),
    )
    if complete:
        log.info(
            "Заявка №%d: получены все расчёты (%d), смета %s руб. / %d сут. -> %s",
            start["number"], start["total"], f"{summary['total_cost_rub']:,}".replace(",", " "),
            summary["duration_days"], session["reply_to"],
        )
    else:
        log.warning(
            "Заявка №%d: таймаут %.0f с, получено %d из %d, неполная смета -> %s",
            start["number"], TIMEOUT, len(estimates), start["total"], session["reply_to"],
        )


def on_message(channel, method, properties, body) -> None:
    message = json.loads(body)
    correlation_id = properties.correlation_id

    if properties.type == "aggregation-start":
        sessions[correlation_id] = {
            "start": message,
            "reply_to": properties.reply_to,
            "estimates": {},
            "deadline": time.monotonic() + TIMEOUT,
        }
        log.info(
            "Заявка №%d (%s): жду расчётов: %d, correlation_id=%s",
            message["number"], message["well_id"], message["total"], correlation_id,
        )
    elif properties.type == "estimate":
        session = sessions.get(correlation_id)
        if session is None:
            reason = "смета уже отправлена" if correlation_id in closed else "неизвестная заявка"
            log.warning("Расчёт %s (часть %d) отброшен: %s.", correlation_id, message["part"], reason)
        else:
            # Ключ — номер части: повторная доставка того же расчёта не задвоит сумму.
            session["estimates"][message["part"]] = message
            start = session["start"]
            log.info(
                "Заявка №%d: расчёт %d/%d (%s) получен, всего %d из %d",
                start["number"], message["part"], start["total"], message["work_type"],
                len(session["estimates"]), start["total"],
            )
            if len(session["estimates"]) == start["total"]:
                complete_aggregate(channel, correlation_id, complete=True)
    else:
        log.warning("Сообщение неизвестного типа %r отброшено.", properties.type)

    channel.basic_ack(delivery_tag=method.delivery_tag)


def main() -> None:
    connection = connect()
    channel = connection.channel()
    channel.queue_declare(queue=ESTIMATES_QUEUE, durable=True)
    channel.confirm_delivery()

    def check_timeouts() -> None:
        now = time.monotonic()
        for correlation_id in [c for c, s in sessions.items() if s["deadline"] <= now]:
            complete_aggregate(channel, correlation_id, complete=False)
        for correlation_id in [c for c, t in closed.items() if now - t > 10 * TIMEOUT]:
            del closed[correlation_id]
        connection.call_later(1, check_timeouts)

    connection.call_later(1, check_timeouts)
    channel.basic_consume(queue=ESTIMATES_QUEUE, on_message_callback=on_message, auto_ack=False)
    log.info("Собираю расчёты из '%s', таймаут %.0f с.", ESTIMATES_QUEUE, TIMEOUT)
    channel.start_consuming()


if __name__ == "__main__":
    main()
