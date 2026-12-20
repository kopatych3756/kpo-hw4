import json
import logging
import os
from datetime import datetime, timezone
from threading import Event
from typing import Callable
import pika
from pydantic import ValidationError
from sqlalchemy import select
from database import SessionLocal
from models import OutboxMessage

PAYMENT_REQUESTS = "payment_requests"
PAYMENT_RESULTS = "payment_results"
logger = logging.getLogger(__name__)


def declare_queues(channel):
    for name in (PAYMENT_REQUESTS, PAYMENT_RESULTS):
        channel.queue_declare(queue=f"{name}.invalid", durable=True)
        channel.queue_declare(
            queue=name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": f"{name}.invalid",
            },
        )


def publish_outbox(channel) -> bool:
    with SessionLocal.begin() as db:
        message = db.scalar(
            select(OutboxMessage)
            .where(OutboxMessage.sent_at.is_(None))
            .order_by(OutboxMessage.created_at, OutboxMessage.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if message is None:
            return False
        channel.basic_publish(
            exchange="",
            routing_key=message.queue_name,
            body=json.dumps(message.payload).encode("utf-8"),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=2,
                message_id=str(message.event_id),
            ),
            mandatory=True,
        )
        message.sent_at = datetime.now(timezone.utc)
    return True


def receive_one(channel, queue: str, handler: Callable[[bytes], None]) -> bool:
    method, _, body = channel.basic_get(queue=queue, auto_ack=False)
    if method is None:
        return False
    try:
        handler(body)
    except ValidationError:
        logger.exception("Invalid event in %s; sending to dead-letter queue", queue)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
    except Exception:
        logger.exception("Event processing failed; message will be retried")
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        raise
    else:
        channel.basic_ack(delivery_tag=method.delivery_tag)
    return True


def run_broker(stop: Event, incoming_queue: str, handler: Callable[[bytes], None]):
    while not stop.is_set():
        connection = None
        try:
            params = pika.URLParameters(os.environ["RABBITMQ_URL"])
            params.heartbeat = 30
            params.socket_timeout = 5
            params.blocked_connection_timeout = 10
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            declare_queues(channel)
            channel.confirm_delivery()
            while not stop.is_set():
                received = receive_one(channel, incoming_queue, handler)
                published = publish_outbox(channel)
                connection.process_data_events(time_limit=0 if received or published else 0.25)
        except Exception:
            logger.exception("Broker worker will reconnect")
            stop.wait(2)
        finally:
            if connection is not None and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    logger.warning("RabbitMQ connection close failed")
