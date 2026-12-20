from contextlib import asynccontextmanager
from threading import Event, Thread
from typing import Annotated, Literal
from uuid import UUID, uuid4
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.orm import Session
from broker import PAYMENT_REQUESTS, PAYMENT_RESULTS, run_broker
from database import Base, engine, get_db
from messaging import apply_result
from models import MAX_AMOUNT, Order, OutboxMessage

UserId = Annotated[int, Header(alias="X-User-Id", gt=0, le=2**63 - 1)]
DbSession = Annotated[Session, Depends(get_db)]


class CreateOrderRequest(BaseModel):
    amount: int = Field(gt=0, le=MAX_AMOUNT, strict=True, description="Kopecks")
    description: str = Field(min_length=1, max_length=1000)


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: int
    amount: int
    description: str
    status: Literal["NEW", "FINISHED", "CANCELLED"]


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    stop = Event()
    worker = Thread(target=run_broker, args=(stop, PAYMENT_RESULTS, apply_result), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(timeout=10)


app = FastAPI(title="Orders Service", lifespan=lifespan)


@app.post("/orders", response_model=OrderResponse, status_code=201)
def create_order(request: CreateOrderRequest, user_id: UserId, db: DbSession):
    order_id = uuid4()
    event_id = uuid4()
    order = Order(
        id=order_id,
        user_id=user_id,
        amount=request.amount,
        description=request.description,
        status="NEW",
    )
    event = OutboxMessage(
        event_id=event_id,
        queue_name=PAYMENT_REQUESTS,
        payload={
            "event_id": str(event_id),
            "type": "PaymentRequested",
            "order_id": str(order_id),
            "user_id": user_id,
            "amount": request.amount,
        },)
    db.add_all([order, event])
    db.commit()
    return OrderResponse(
        id=order_id,
        user_id=user_id,
        amount=request.amount,
        description=request.description,
        status="NEW",)


@app.get("/orders", response_model=list[OrderResponse])
def list_orders(user_id: UserId, db: DbSession):
    return db.scalars(
        select(Order)
        .where(Order.user_id == user_id)
        .order_by(Order.created_at.desc(), Order.id)
    ).all()


@app.get("/orders/{order_id}", response_model=OrderResponse)
def get_order(order_id: UUID, user_id: UserId, db: DbSession):
    order = db.get(Order, order_id)
    if order is None or order.user_id != user_id:
        raise HTTPException(404, "Order not found")
    return order


