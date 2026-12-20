from contextlib import asynccontextmanager
from threading import Event, Thread
from typing import Annotated
from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from broker import PAYMENT_REQUESTS, run_broker
from database import Base, engine, get_db
from messaging import run_inbox, save_request
from models import Account, MAX_BALANCE

UserId = Annotated[int, Header(alias="X-User-Id", gt=0, le=2**63 - 1)]
DbSession = Annotated[Session, Depends(get_db)]


class TopUpRequest(BaseModel):
    amount: int = Field(gt=0, le=MAX_BALANCE, strict=True, description="Kopecks")


class AccountResponse(BaseModel):
    user_id: int
    balance: int = Field(description="Kopecks")


@asynccontextmanager
async def lifespan(app: FastAPI):
    Base.metadata.create_all(bind=engine)
    stop = Event()
    workers = [
        Thread(target=run_broker, args=(stop, PAYMENT_REQUESTS, save_request), daemon=True),
        Thread(target=run_inbox, args=(stop,), daemon=True),
    ]
    for worker in workers:
        worker.start()
    try:
        yield
    finally:
        stop.set()
        for worker in workers:
            worker.join(timeout=10)


app = FastAPI(title="Payments Service", lifespan=lifespan)


@app.post("/accounts", response_model=AccountResponse, status_code=201)
def create_account(user_id: UserId, db: DbSession):
    account = Account(user_id=user_id, balance=0, version=0)
    db.add(account)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        raise HTTPException(409, "Account already exists")
    return AccountResponse(user_id=user_id, balance=0)


@app.post("/accounts/top-up", response_model=AccountResponse)
def top_up(request: TopUpRequest, user_id: UserId, db: DbSession):
    account = db.get(Account, user_id, with_for_update=True)
    if account is None:
        raise HTTPException(404, "Account not found")
    new_balance = account.balance + request.amount
    if new_balance > MAX_BALANCE:
        raise HTTPException(409, "Balance limit exceeded")
    account.balance = new_balance
    account.version += 1
    db.commit()
    return AccountResponse(user_id=user_id, balance=new_balance)


@app.get("/accounts/balance", response_model=AccountResponse)
def get_balance(user_id: UserId, db: DbSession):
    account = db.get(Account, user_id)
    if account is None:
        raise HTTPException(404, "Account not found")
    return AccountResponse(user_id=user_id, balance=account.balance)
