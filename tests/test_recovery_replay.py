"""Safe unit test for Central -> Fragment recovery. No MySQL server is contacted."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import requests
import node_startup

# app.py initializes startup services on import; prevent real DB activity in this test.
with patch.object(node_startup, "main"):
    import app as payment_app


class RecoveryReplayTests(unittest.TestCase):
    def test_failed_delivery_remains_pending_until_retry_succeeds(self):
        payment = {
            "payment_id": 41,
            "customer_id": 7,
            "store_id": 1,
            "rental_id": 9,
            "amount": "3.50",
            "payment_date": "2025-01-01 12:00:00",
        }
        queued = SimpleNamespace(
            id=77,
            operation_type="PUT",
            payload_json=json.dumps(payment),
        )

        # Simulate two reads of the same still-pending recovery record,
        # and one successful status UPDATE after the second delivery.
        conn = MagicMock()
        conn.execute.side_effect = [
            SimpleNamespace(all=lambda: [queued]),
            SimpleNamespace(all=lambda: [queued]),
            MagicMock(),
        ]

        with patch.object(payment_app, "replicate_to_fragment") as deliver:
            deliver.side_effect = [
                requests.ConnectionError("Simulated: Node 2 is offline"),
                None,
            ]

            # Attempt 1: delivery fails, so no COMPLETED update is executed.
            with self.assertRaises(requests.ConnectionError):
                payment_app.replay_replication(conn, payment_id=41, target_node=2)
            self.assertEqual(conn.execute.call_count, 1)
            self.assertIn("status = 'PENDING'", str(conn.execute.call_args.args[0]))

            # Attempt 2: same queued record is delivered and acknowledged.
            payment_app.replay_replication(conn, payment_id=41, target_node=2)

        self.assertEqual(deliver.call_count, 2)
        deliver.assert_any_call("PUT", 1, payment, 77)
        self.assertEqual(conn.execute.call_count, 3)
        self.assertIn("SET status = 'COMPLETED'", str(conn.execute.call_args.args[0]))
        self.assertEqual(conn.execute.call_args.args[1], {"id": 77})


if __name__ == "__main__":
    unittest.main()
