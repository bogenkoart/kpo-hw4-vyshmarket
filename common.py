import os
from typing import Annotated

import psycopg
from fastapi import Header
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import BaseModel, Field

SERVICE = os.environ["SERVICE"]
User = Annotated[str, Header(alias="X-User-Id", pattern=r"^[A-Za-z0-9_-]{1,64}$")]


class Amount(BaseModel):
    amount: int = Field(strict=True, gt=0, le=10**12, description="Сумма в копейках")


def connect():
    return psycopg.connect(
        host=f"{SERVICE}-db", user="postgres", password="local_demo",
        dbname="postgres", connect_timeout=3, row_factory=dict_row,
        options="-c statement_timeout=10000",
    )


def enqueue(db, event):
    db.execute("INSERT INTO outbox (payload) VALUES (%s)", (Jsonb(event),))
