import concurrent.futures
import json
import secrets
import subprocess
import time
import unittest
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import UUID

BASE = "http://127.0.0.1:8080"


def request(method, path, user_id, payload=None):
    data = None if payload is None else json.dumps(payload).encode()
    req = Request(
        BASE + path,
        data=data,
        headers={"X-User-Id": str(user_id), "Content-Type": "application/json"},
        method=method,)
    try:
        with urlopen(req, timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as exc:
        return exc.code, json.loads(exc.read())


def unique_user():
    return secrets.randbelow(10**12) + 10**12


def wait_until(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (URLError, ValueError):
            pass
        time.sleep(0.5)
    raise AssertionError("Timed out waiting for expected result")


def wait_order(user, order_id):
    def finished():
        code, result = request("GET", f"/orders/{order_id}", user)
        if code == 200 and result["status"] != "NEW":
            return result
        return None
    return wait_until(finished)


def docker(*args):
    return subprocess.check_output(
        ["docker", "compose", "exec", "-T", *args],
        text=True,
        timeout=30,
    ).strip()


def republish_request(order_id):
    script = """
import json, os, sys
from uuid import uuid4
import pika
from sqlalchemy import text
from database import SessionLocal
from broker import declare_queues, PAYMENT_REQUESTS

with SessionLocal() as db:
    payload = db.execute(
        text("SELECT payload FROM outbox WHERE payload->>'order_id' = :id"),
        {"id": sys.argv[1]},
    ).scalar_one()
connection = pika.BlockingConnection(pika.URLParameters(os.environ["RABBITMQ_URL"]))
channel = connection.channel()
declare_queues(channel)
channel.confirm_delivery()
new_id = str(uuid4())
for event_id in (payload["event_id"], new_id):
    duplicate = dict(payload, event_id=event_id)
    channel.basic_publish(
        exchange="", routing_key=PAYMENT_REQUESTS,
        body=json.dumps(duplicate).encode(),
        properties=pika.BasicProperties(delivery_mode=2, message_id=event_id),
        mandatory=True,
    )
connection.close()
print(new_id)
"""
    return str(UUID(docker("orders-service", "python", "-c", script, order_id)))


class MarketTests(unittest.TestCase):
    def account(self, user, amount=0):
        self.assertEqual(request("POST", "/accounts", user)[0], 201)
        if amount:
            self.assertEqual(
                request("POST", "/accounts/top-up", user, {"amount": amount})[0],
                200,)

    def balance(self, user):
        code, result = request("GET", "/accounts/balance", user)
        self.assertEqual(code, 200)
        return result["balance"]

    def order(self, user, amount):
        code, result = request("POST", "/orders", user, {"amount": amount, "description": "Test"})
        self.assertEqual(code, 201)
        self.assertEqual(result["status"], "NEW")
        return result["id"]

    def test_success_and_duplicates(self):
        user = unique_user()
        self.account(user, 100000)
        order_id = self.order(user, 30000)
        self.assertEqual(wait_order(user, order_id)["status"], "FINISHED")
        self.assertEqual(self.balance(user), 70000)
        duplicate_id = republish_request(order_id)
        def processed():
            result = docker(
                "payments-db", "psql", "-U", "payments_user", "-d", "payments_db",
                "-tA", "-c",
                "SELECT count(*) FROM inbox WHERE event_id = "
                f"'{duplicate_id}' AND processed_at IS NOT NULL",)
            return result == "1"

        wait_until(processed)
        self.assertEqual(self.balance(user), 70000)
        self.assertEqual(
            docker(
                "payments-db", "psql", "-U", "payments_user", "-d", "payments_db",
                "-tA", "-c", f"SELECT count(*) FROM payments WHERE order_id = '{order_id}'",
            ),
            "1",)

    def test_insufficient_and_missing_account(self):
        user = unique_user()
        self.account(user, 10000)
        self.assertEqual(wait_order(user, self.order(user, 20000))["status"], "CANCELLED")
        self.assertEqual(self.balance(user), 10000)
        missing_user = unique_user()
        self.assertEqual(wait_order(missing_user, self.order(missing_user, 100))["status"], "CANCELLED")

    def test_parallel_orders(self):
        user = unique_user()
        self.account(user, 10000)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            ids = list(pool.map(lambda amount: self.order(user, amount), (7000, 8000)))
        results = [wait_order(user, order_id) for order_id in ids]
        self.assertEqual(sorted(r["status"] for r in results), ["CANCELLED", "FINISHED"])
        paid = sum(r["amount"] for r in results if r["status"] == "FINISHED")
        self.assertEqual(self.balance(user), 10000 - paid)

    def test_parallel_topup_and_orders(self):
        user = unique_user()
        self.account(user, 10000)

        def topup():
            self.assertEqual(request("POST", "/accounts/top-up", user, {"amount": 1000})[0], 200)

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            topups = [pool.submit(topup) for _ in range(10)]
            orders = [pool.submit(self.order, user, 1000) for _ in range(5)]
            for task in topups:
                task.result()
            ids = [task.result() for task in orders]

        for order_id in ids:
            self.assertEqual(wait_order(user, order_id)["status"], "FINISHED")
        self.assertEqual(self.balance(user), 15000)

    def test_account_validation_and_order_isolation(self):
        user, other = unique_user(), unique_user()
        self.account(user, 1000)
        self.assertEqual(request("POST", "/accounts", user)[0], 409)
        self.assertEqual(request("POST", "/accounts/top-up", user, {"amount": -1})[0], 422)
        self.assertEqual(request("GET", "/accounts/balance", other)[0], 404)
        self.assertEqual(request("POST", "/orders", user, {"amount": 0, "description": "bad"})[0], 422,)
        order_id = self.order(user, 100)
        self.assertEqual(wait_order(user, order_id)["status"], "FINISHED")
        self.assertEqual(request("GET", f"/orders/{order_id}", other)[0], 404)
        self.assertEqual(request("GET", "/orders", other), (200, []))
        self.assertIn(order_id, [order["id"] for order in request("GET", "/orders", user)[1]])


if __name__ == "__main__":
    unittest.main()
