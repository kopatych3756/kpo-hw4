import logging
from datetime import datetime, timezone
from threading import Event
from typing import Literal
from uuid import UUID, uuid4
from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from broker import PAYMENT_RESULTS
from database import SessionLocal
from models import Account, InboxMessage, MAX_BALANCE, OutboxMessage, Payment

logger = logging.getLogger(__name__)


class PaymentRequested(BaseModel):
    event_id: UUID
    type: Literal["PaymentRequested"]
    order_id: UUID
    user_id: int = Field(gt=0, le=2**63 - 1, strict=True)
    amount: int = Field(gt=0, le=MAX_BALANCE, strict=True)


def save_request(body: bytes):
    event = PaymentRequested.model_validate_json(body)
    with SessionLocal.begin() as db:
        db.execute(
            insert(InboxMessage)
            .values(event_id=event.event_id, payload=event.model_dump(mode="json"))
            .on_conflict_do_nothing(index_elements=[InboxMessage.event_id]))


def debit(db, user_id: int, amount: int) -> str | None:
    for _ in range(20):
        row = db.execute(select(Account.balance, Account.version).where(Account.user_id == user_id)).one_or_none()
        if row is None:
            return "ACCOUNT_NOT_FOUND"
        if row.balance < amount:
            return "INSUFFICIENT_FUNDS"
        changed = db.execute(
            update(Account)
            .where(
                Account.user_id == user_id,
                Account.version == row.version,
                Account.balance >= amount,
            )
            .values(
                balance=Account.balance - amount,
                version=Account.version + 1,
            )
            .returning(Account.user_id)
        ).scalar_one_or_none()
        if changed is not None:
            return None
    raise RuntimeError("Too many concurrent balance changes")


def process_inbox() -> bool:
    with SessionLocal.begin() as db:
        message = db.scalar(
            select(InboxMessage)
            .where(InboxMessage.processed_at.is_(None))
            .order_by(InboxMessage.created_at, InboxMessage.event_id)
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        if message is None:
            return False
        event = PaymentRequested.model_validate(message.payload)
        reserved = db.execute(
            insert(Payment)
            .values(
                order_id=event.order_id,
                user_id=event.user_id,
                amount=event.amount,
                status="PROCESSING",
            )
            .on_conflict_do_nothing(index_elements=[Payment.order_id])
            .returning(Payment.order_id)
        ).scalar_one_or_none()
        if reserved is not None:
            reason = debit(db, event.user_id, event.amount)
            payment = db.get(Payment, event.order_id)
            payment.status = "SUCCEEDED" if reason is None else "FAILED"
            payment.reason = reason
            result_id = uuid4()
            db.add(
                OutboxMessage(
                    event_id=result_id,
                    queue_name=PAYMENT_RESULTS,
                    payload={
                        "event_id": str(result_id),
                        "type": (
                            "PaymentSucceeded" if reason is None else "PaymentFailed"
                        ),
                        "order_id": str(event.order_id),
                        "user_id": event.user_id,
                        "amount": event.amount,
                        "reason": reason,
                    },
                )
            )
        message.processed_at = datetime.now(timezone.utc)
    return True


def run_inbox(stop: Event):
    while not stop.is_set():
        try:
            if not process_inbox():
                stop.wait(0.25)
        except Exception:
            logger.exception("Inbox processing failed; retrying")
            stop.wait(2)
