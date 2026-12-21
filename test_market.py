"""Run inside the payments container against the live Compose stack."""
import json
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

import pika

from common import connect
from messaging import REQUESTS, RESULTS, broker
from payments import pay

ACCOUNT = "/payments/account"
ORDERS = "/orders/"


def send(queue, payload, count):
    with broker() as connection:
        channel = connection.channel()
        channel.confirm_delivery()
        for _ in range(count):
            channel.basic_publish(
                exchange="", routing_key=queue, mandatory=True,
                body=json.dumps(payload).encode(),
                properties=pika.BasicProperties(delivery_mode=2, message_id=str(uuid4())),
            )


class Market(unittest.TestCase):
    def setUp(self):
        self.user = uuid4().hex

    def call(self, path, body=None, code=200, user=None):
        headers = {"Content-Type": "application/json", "X-User-Id": user or self.user}
        request = Request("http://gateway" + path, headers=headers,
                          data=None if body is None else json.dumps(body).encode())
        try:
            response = urlopen(request, timeout=10)
        except HTTPError as exc:
            response = exc
        with response:
            data = json.load(response)
            self.assertEqual(response.code, code, data)
            return data

    def fund(self, amount):
        self.assertEqual(self.call(ACCOUNT, {}, 201)["balance"], 0)
        self.call(ACCOUNT + "/top-up", {"amount": amount})

    def order(self, amount):
        data = self.call(ORDERS, {"amount": amount, "description": "Кружка"}, 202)
        self.assertEqual(data["status"], "NEW")
        return data["id"]

    def result(self, key):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            status = self.call(ORDERS + key)["status"]
            if status != "NEW":
                return status
            time.sleep(0.15)
        self.fail(f"{key} still NEW")

    def test_api(self):
        self.fund(1000)
        self.call(ACCOUNT, {}, 409)
        key = self.order(250)
        self.assertEqual(self.result(key), "FINISHED")
        self.assertEqual(self.call(ACCOUNT)["balance"], 750)
        self.assertEqual(self.call(ORDERS)[0]["id"], key)
        self.call(ORDERS + key, code=404, user=uuid4().hex)
        self.assertEqual(self.call(ORDERS, user=uuid4().hex), [])

    def test_rejections(self):
        self.call(ACCOUNT, code=404)
        self.call(ACCOUNT + "/top-up", {"amount": 10}, 404)
        self.assertEqual(self.result(self.order(10)), "CANCELLED")
        self.fund(9)
        self.assertEqual(self.result(self.order(10)), "CANCELLED")
        self.assertEqual(self.call(ACCOUNT)["balance"], 9)

    def test_validation(self):
        self.fund(10)
        for value in (0, -1, 1.5, True, "12", 10**12 + 1):
            self.call(ACCOUNT + "/top-up", {"amount": value}, 422)
            self.call(ORDERS, {"amount": value, "description": "x"}, 422)
        self.call(ORDERS, {"amount": 10, "description": "  "}, 422)
        self.assertEqual(self.call(ACCOUNT)["balance"], 10)

    def test_duplicate_messages(self):
        self.fund(1000)
        key = self.order(100)
        self.assertEqual(self.result(key), "FINISHED")
        send(REQUESTS, {"order_id": key, "user_id": self.user, "amount": 100}, 10)
        send(RESULTS, {"order_id": key, "status": "CANCELLED"}, 3)
        # A subsequent order passes through both FIFO queues after the replays.
        self.assertEqual(self.result(self.order(1)), "FINISHED")
        self.assertEqual(self.result(key), "FINISHED")
        self.assertEqual(self.call(ACCOUNT)["balance"], 899)

    def test_concurrent_debits(self):
        self.fund(500)
        with ThreadPoolExecutor(10) as pool:
            keys = list(pool.map(self.order, [100] * 12))
        statuses = [self.result(key) for key in keys]
        self.assertEqual(statuses.count("FINISHED"), 5)
        self.assertEqual(statuses.count("CANCELLED"), 7)
        self.assertEqual(self.call(ACCOUNT)["balance"], 0)

    def test_concurrent_inbox_and_topups(self):
        self.fund(1000)
        event = {"order_id": str(uuid4()), "user_id": self.user, "amount": 200}

        def operation(index):
            if index % 2:
                self.call(ACCOUNT + "/top-up", {"amount": 10})
            else:
                with connect() as db:
                    pay(db, event)

        with ThreadPoolExecutor(12) as pool:
            list(pool.map(operation, range(40)))
        self.assertEqual(self.call(ACCOUNT)["balance"], 1000)

    def test_racing_distinct_orders(self):
        self.fund(300)
        def attempt(_):
            event = {"order_id": str(uuid4()), "user_id": self.user, "amount": 100}
            with connect() as db:
                pay(db, event)
                row = db.execute(
                    "SELECT payload FROM outbox WHERE payload->>'order_id'=%s",
                    (event["order_id"],),
                ).fetchone()
                return row["payload"]["status"]

        with ThreadPoolExecutor(10) as pool:
            results = list(pool.map(attempt, range(15)))
        self.assertEqual(results.count("FINISHED"), 3)
        self.assertEqual(results.count("CANCELLED"), 12)
        self.assertEqual(self.call(ACCOUNT)["balance"], 0)

    def test_rollback(self):
        self.fund(500)
        event = {"order_id": str(uuid4()), "user_id": self.user, "amount": 200}
        with self.assertRaises(RuntimeError):
            with connect() as db:
                pay(db, event)
                raise RuntimeError("simulate failure before commit")
        self.assertEqual(self.call(ACCOUNT)["balance"], 500)
        with connect() as db:
            for sql in ("SELECT 1 FROM inbox WHERE order_id=%s",
                        "SELECT 1 FROM outbox WHERE payload->>'order_id'=%s"):
                self.assertIsNone(db.execute(sql, (event["order_id"],)).fetchone())
            pay(db, event)
        self.assertEqual(self.call(ACCOUNT)["balance"], 300)

    def test_swagger(self):
        for service in ("orders", "payments"):
            spec = self.call(f"/{service}/openapi.json")
            self.assertEqual(spec["servers"][0]["url"], "/" + service)
            self.assertEqual(sum(map(len, spec["paths"].values())), 3)
            with urlopen(f"http://gateway/{service}/docs", timeout=5) as page:
                self.assertIn(f"/{service}/openapi.json".encode(), page.read())
