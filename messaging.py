"""Each service owns one outgoing queue and consumes the other service's queue."""
import json
import logging
from contextlib import asynccontextmanager
from threading import Event, Thread

import pika
from fastapi import FastAPI

from common import SERVICE, connect

REQUESTS = "payment.requests"
RESULTS = "payment.results"
OUTBOX = """
CREATE TABLE IF NOT EXISTS outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload jsonb NOT NULL
);
"""
log = logging.getLogger("uvicorn.error")


def broker():
    return pika.BlockingConnection(pika.ConnectionParameters(
        host="broker", credentials=pika.PlainCredentials("market", "local_demo"),
        heartbeat=30, blocked_connection_timeout=10, socket_timeout=4,
    ))


def publish(channel, stop, queue):
    channel.confirm_delivery()
    with connect() as db:
        while not stop.is_set():
            with db.transaction():
                row = db.execute(
                    "SELECT * FROM outbox ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED"
                ).fetchone()
                if row:
                    channel.basic_publish(
                        exchange="", routing_key=queue, mandatory=True,
                        properties=pika.BasicProperties(
                            delivery_mode=2, content_type="application/json",
                            message_id=str(row["payload"]["order_id"]),
                        ),
                        body=json.dumps(row["payload"]).encode(),
                    )
                    # Only delete after the broker confirms persistent delivery.
                    db.execute("DELETE FROM outbox WHERE id=%s", (row["id"],))
            if not row:
                channel.connection.process_data_events(time_limit=0.15)


def consume(channel, stop, queue, handler):
    channel.basic_qos(prefetch_count=1)
    for method, _, body in channel.consume(queue, inactivity_timeout=0.5):
        if stop.is_set():
            return
        if method is None:
            continue
        with connect() as db:
            handler(db, json.loads(body))
        # The connection context has committed. A crash before ACK causes replay.
        channel.basic_ack(method.delivery_tag)


def worker(stop, operation, *args):
    while not stop.is_set():
        try:
            with broker() as connection:
                channel = connection.channel()
                for queue in (REQUESTS, RESULTS):
                    channel.queue_declare(queue=queue, durable=True)
                operation(channel, stop, *args)
        except Exception:
            log.exception("Messaging worker %s will retry", operation.__name__)
            stop.wait(2)


def application(schema, handler):
    outgoing, incoming = ((REQUESTS, RESULTS) if SERVICE == "orders"
                          else (RESULTS, REQUESTS))

    @asynccontextmanager
    async def lifespan(app):
        with connect() as db:
            db.execute(OUTBOX + schema)
        stop = Event()
        threads = [
            Thread(target=worker, args=(stop, publish, outgoing), daemon=True),
            Thread(target=worker, args=(stop, consume, incoming, handler), daemon=True),
        ]
        for thread in threads:
            thread.start()
        try:
            yield
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=3)

    app = FastAPI(title=f"ВышМаркет · {SERVICE.title()}", root_path=f"/{SERVICE}",
                  lifespan=lifespan)

    @app.get("/health", include_in_schema=False)
    def health():
        with connect() as db:
            db.execute("SELECT 1")
        return {"status": "ok"}

    return app
