from fastapi import HTTPException
from pydantic import BaseModel

from common import Amount, User, connect, enqueue
from messaging import application

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    user_id text PRIMARY KEY,
    balance numeric(30,0) NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE IF NOT EXISTS inbox (
    order_id uuid PRIMARY KEY,
    user_id text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    received_at timestamptz NOT NULL DEFAULT now()
);
"""


class Account(BaseModel):
    user_id: str
    balance: int


def pay(db, event):
    key, user, amount = event["order_id"], event["user_id"], event["amount"]
    inserted = db.execute(
        """INSERT INTO inbox(order_id,user_id,amount) VALUES (%s,%s,%s)
           ON CONFLICT (order_id) DO NOTHING""", (key, user, amount)
    )
    if not inserted.rowcount:
        return
    debit = db.execute(
        """UPDATE accounts SET balance=balance-%s
           WHERE user_id=%s AND balance >= %s""", (amount, user, amount)
    )
    enqueue(db, {"order_id": key, "status": "FINISHED" if debit.rowcount else "CANCELLED"})


app = application(SCHEMA, pay)


@app.post("/account", status_code=201, summary="Открыть единственный счёт")
def create_account(user_id: User) -> Account:
    with connect() as db:
        row = db.execute(
            "INSERT INTO accounts(user_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING *",
            (user_id,),
        ).fetchone()
        if not row:
            raise HTTPException(409, "Счёт уже существует")
        return Account(**row)


@app.post("/account/top-up", summary="Пополнить счёт в копейках")
def top_up(user_id: User, data: Amount) -> Account:
    with connect() as db:
        row = db.execute(
            "UPDATE accounts SET balance=balance+%s WHERE user_id=%s RETURNING *",
            (data.amount, user_id),
        ).fetchone()
        if not row:
            raise HTTPException(404, "Счёт не найден")
        return Account(**row)


@app.get("/account", summary="Получить баланс в копейках")
def balance(user_id: User) -> Account:
    with connect() as db:
        row = db.execute("SELECT * FROM accounts WHERE user_id=%s", (user_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Счёт не найден")
        return Account(**row)
