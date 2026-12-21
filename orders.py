from typing import Literal
from uuid import UUID

from fastapi import HTTPException
from pydantic import Field

from common import Amount, User, connect, enqueue
from messaging import application

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id text NOT NULL,
    amount bigint NOT NULL CHECK (amount > 0),
    description text NOT NULL,
    status text NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW','FINISHED','CANCELLED')),
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS customer_orders ON orders(user_id, created_at DESC);
"""


class NewOrder(Amount):
    description: str = Field(min_length=1, max_length=500, pattern=r"\S")


class Order(NewOrder):
    id: UUID
    user_id: str
    status: Literal["NEW", "FINISHED", "CANCELLED"]


def apply_result(db, event):
    db.execute(
        "UPDATE orders SET status=%s WHERE id=%s AND status='NEW'",
        (event["status"], event["order_id"]),
    )


app = application(SCHEMA, apply_result)


@app.post("/", status_code=202, summary="Создать заказ и запустить оплату")
def create_order(user_id: User, data: NewOrder) -> Order:
    with connect() as db:
        row = db.execute(
            """INSERT INTO orders(user_id,amount,description)
               VALUES (%s,%s,%s) RETURNING *""",
            (user_id, data.amount, data.description),
        ).fetchone()
        enqueue(db, {"order_id": str(row["id"]), "user_id": user_id, "amount": data.amount})
        return Order(**row)


@app.get("/", summary="Мои заказы")
def list_orders(user_id: User) -> list[Order]:
    with connect() as db:
        return db.execute(
            "SELECT * FROM orders WHERE user_id=%s ORDER BY created_at DESC, id",
            (user_id,),
        ).fetchall()


@app.get("/{order_id}", summary="Статус и данные заказа")
def get_order(user_id: User, order_id: UUID) -> Order:
    with connect() as db:
        row = db.execute(
            "SELECT * FROM orders WHERE id=%s AND user_id=%s", (order_id, user_id)
        ).fetchone()
        if not row:
            raise HTTPException(404, "Заказ не найден")
        return Order(**row)
