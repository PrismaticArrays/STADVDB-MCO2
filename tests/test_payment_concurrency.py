from contextlib import nullcontext
import threading
import time
import unittest
from unittest.mock import patch

import node_startup

with patch.object(node_startup, "main"):
    import app as payment_app


class _NamedLock:
    def __init__(self):
        self._condition = threading.Condition()
        self._held = False
        self._waiters = 0

    def acquire(self, timeout):
        deadline = time.monotonic() + timeout
        with self._condition:
            if self._held:
                self._waiters += 1
                self._condition.notify_all()
                try:
                    while self._held:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return False
                        self._condition.wait(remaining)
                finally:
                    self._waiters -= 1
            self._held = True
            return True

    def release(self):
        with self._condition:
            self._held = False
            self._condition.notify_all()

    def wait_for_waiters(self, count, timeout):
        with self._condition:
            return self._condition.wait_for(
                lambda: self._waiters >= count, timeout
            )


class _FakeLockConnection:
    invalidated = False

    def __init__(self, engine):
        self._engine = engine

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def begin(self):
        return nullcontext()

    def execute(self, statement, params):
        sql = str(statement)
        lock = self._engine.lock_for(params["lock_name"])
        if "GET_LOCK" in sql:
            acquired = lock.acquire(params["timeout"])
            return _ScalarResult(1 if acquired else 0)
        if "RELEASE_LOCK" in sql:
            lock.release()
            return _ScalarResult(1)
        raise AssertionError(f"Unexpected lock statement: {sql}")


class _ScalarResult:
    def __init__(self, value):
        self._value = value

    def scalar(self):
        return self._value


class _FakeLockEngine:
    def __init__(self):
        self._guard = threading.Lock()
        self._locks = {}

    def connect(self):
        return _FakeLockConnection(self)

    def lock_for(self, name):
        with self._guard:
            return self._locks.setdefault(name, _NamedLock())


class PaymentConcurrencyTests(unittest.TestCase):
    def setUp(self):
        self.original_node_num = payment_app.app.config.get("NODE_NUM")
        payment_app.app.config["NODE_NUM"] = 1

    def tearDown(self):
        payment_app.app.config["NODE_NUM"] = self.original_node_num

    def test_same_payment_writes_stay_serialized_through_replication(self):
        engine = _FakeLockEngine()
        first_replication_started = threading.Event()
        allow_first_replication_to_finish = threading.Event()
        change_calls = []
        errors = []

        def replicate(_connection, _payment_id):
            if not first_replication_started.is_set():
                first_replication_started.set()
                if not allow_first_replication_to_finish.wait(2):
                    raise AssertionError("Timed out waiting to finish replication")

        def write(payment_id):
            try:
                payment_app.central_write("DELETE", {"payment_id": payment_id})
            except Exception as error:
                errors.append(error)

        with patch.object(payment_app, "engine", engine):
            with patch.object(
                payment_app,
                "change_central_payment",
                side_effect=lambda _connection, _method, values: change_calls.append(
                    values["payment_id"]
                ),
            ):
                with patch.object(
                    payment_app, "flush_central_replication", side_effect=replicate
                ):
                    first = threading.Thread(target=write, args=(41,))
                    second = threading.Thread(target=write, args=(41,))
                    first.start()
                    try:
                        self.assertTrue(first_replication_started.wait(1))
                        second.start()
                        lock = engine.lock_for("mco2-payment-41")
                        self.assertTrue(lock.wait_for_waiters(1, 1))
                        self.assertEqual(change_calls, [41])
                    finally:
                        allow_first_replication_to_finish.set()
                        first.join(2)
                        if second.ident is not None:
                            second.join(2)

        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(change_calls, [41, 41])

    def test_different_payment_writes_can_overlap(self):
        engine = _FakeLockEngine()
        both_writes_entered = threading.Event()
        allow_writes_to_finish = threading.Event()
        state_guard = threading.Lock()
        active_writes = 0
        max_active_writes = 0
        errors = []

        def change(_connection, _method, _values):
            nonlocal active_writes, max_active_writes
            with state_guard:
                active_writes += 1
                max_active_writes = max(max_active_writes, active_writes)
                if active_writes == 2:
                    both_writes_entered.set()
            try:
                if not allow_writes_to_finish.wait(2):
                    raise AssertionError("Timed out waiting for the other write")
            finally:
                with state_guard:
                    active_writes -= 1

        def write(payment_id):
            try:
                payment_app.central_write("DELETE", {"payment_id": payment_id})
            except Exception as error:
                errors.append(error)

        with patch.object(payment_app, "engine", engine):
            with patch.object(payment_app, "change_central_payment", side_effect=change):
                with patch.object(payment_app, "flush_central_replication"):
                    first = threading.Thread(target=write, args=(41,))
                    second = threading.Thread(target=write, args=(42,))
                    first.start()
                    second.start()
                    try:
                        both_entered = both_writes_entered.wait(1)
                    finally:
                        allow_writes_to_finish.set()
                        first.join(2)
                        second.join(2)

        self.assertTrue(both_entered)
        self.assertFalse(first.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(max_active_writes, 2)


if __name__ == "__main__":
    unittest.main()
