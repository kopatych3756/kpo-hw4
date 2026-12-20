from typing import Literal
from uuid import UUID
from pydantic import BaseModel, Field
from sqlalchemy import update
from database import SessionLocal
from models import MAX_AMOUNT, Order


class PaymentResult(BaseModel):
    event_id: UUID
    type: Literal["PaymentSucceeded", "PaymentFailed"]
    order_id: UUID
    user_id: int = Field(gt=0, le=2**63 - 1, strict=True)
    amount: int = Field(gt=0, le=MAX_AMOUNT, strict=True)
    reason: str | None = None


def apply_result(body: bytes):
    event = PaymentResult.model_validate_json(body)
    new_status = "FINISHED" if event.type == "PaymentSucceeded" else "CANCELLED"
    with SessionLocal.begin() as db:
        db.execute(
            update(Order)
            .where(
                Order.id == event.order_id,
                Order.user_id == event.user_id,
                Order.amount == event.amount,
                Order.status == "NEW",
            ).values(status=new_status))
