from contextlib import contextmanager
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch
from datetime import datetime
import node_startup

with patch.object(node_startup, "main"):
    import app as payment_app


class TransactionRoutingTests(unittest.TestCase):
    def setUp(self):
        self.original_config = {
            key: payment_app.app.config.get(key)
            for key in (
                "NODE_NUM",
                "NODE1_URL",
                "NODE2_URL",
                "LOCAL_SHARED_DATABASE",
            )
        }

    def tearDown(self):
        payment_app.app.config.update(self.original_config)

    def test_partition_node_maps_to_its_store_fragment(self):
        payment_app.app.config["NODE_NUM"] = 3

        self.assertEqual(payment_app.node_fragment_store_id(), 2)

    def test_partition_read_is_limited_to_its_store_fragment(self):
        payment_app.app.config.update(
            LOCAL_SHARED_DATABASE=True,
            NODE_NUM=2,
        )
        connection = MagicMock()
        mock_engine = MagicMock()
        mock_engine.connect.return_value.__enter__.return_value = connection
        frame = MagicMock()
        frame.to_dict.return_value = []

        with patch.object(payment_app, "engine", mock_engine):
            with patch.object(payment_app.pd, "read_sql", return_value=frame) as read_sql:
                self.assertEqual(payment_app.get_payments(), [])

        query = str(read_sql.call_args.args[0])
        self.assertIn("WHERE store_id = :store_id", query)
        self.assertIn("FROM payment_node2", query)
        self.assertEqual(read_sql.call_args.kwargs["params"], {"store_id": 1})

    def test_partition_write_is_forwarded_to_central_node(self):
        payment_app.app.config.update(
            NODE_NUM=2,
            NODE1_URL="http://central.test",
            LOCAL_SHARED_DATABASE=False,
        )
        response = MagicMock(status_code=200)
        response.json.return_value = {"success": True}
        connection = MagicMock()
        queued = SimpleNamespace(id=12, request_id="queued-request", operation_type="DELETE",
                                 payload_json='{"payment_id": 41}')
        connection.execute.side_effect = [
            SimpleNamespace(lastrowid=12),
            MagicMock(all=MagicMock(return_value=[queued])),
            MagicMock(),
        ]

        @contextmanager
        def locked_connection(node_id, payment_id):
            self.assertEqual((node_id, payment_id), (2, 41))
            yield connection

        with patch.object(payment_app, "fragment_write_lock", locked_connection):
            with patch.object(payment_app.requests, "request", return_value=response) as send:
                result = payment_app.submit_payment_write("DELETE", {"payment_id": 41})

        self.assertEqual(result, "COMPLETED")
        statements = [str(call.args[0]) for call in connection.execute.call_args_list]
        self.assertIn("INSERT INTO payment_write_outbox", statements[0])
        self.assertIn("UPDATE payment_write_outbox", statements[-1])
        send.assert_called_once_with(
            "DELETE",
            "http://central.test/internal/payment",
            data={"payment_id": 41},
            headers={"X-Payment-Request-ID": "queued-request"},
            timeout=(2, 9),
        )
        response.raise_for_status.assert_called_once_with()

    def test_local_nodes_keep_separate_payment_copies(self):
        payment_app.app.config.update(
            LOCAL_SHARED_DATABASE=True,
            NODE_NUM=2,
        )
        self.assertEqual(payment_app.payment_table(), "payment_node2")

        payment_app.app.config["NODE_NUM"] = 3
        self.assertEqual(payment_app.payment_table(), "payment_node3")

    def test_local_replication_uses_the_same_http_path(self):
        payment_app.app.config.update(
            LOCAL_SHARED_DATABASE=True,
            NODE_NUM=1,
            NODE2_URL="http://127.0.0.1:5002",
        )
        response = MagicMock()
        response.json.return_value = {"success": True}

        with patch.object(
            payment_app.requests, "request", return_value=response
        ) as send:
            payment_app.replicate_to_fragment(
                "DELETE", 1, {"payment_id": 41}, recovery_id=12
            )

        send.assert_called_once_with(
            "DELETE",
            "http://127.0.0.1:5002/internal/payment/replicate",
            data={"payment_id": 41},
            headers={"X-Replication-ID": "12"},
            timeout=(1, 3),
        )
        response.raise_for_status.assert_called_once_with()

    def test_replica_endpoint_writes_to_local_nodes_copy(self):
        payment_app.app.config.update(
            LOCAL_SHARED_DATABASE=True,
            NODE_NUM=2,
        )
        connection = MagicMock()
        mock_engine = MagicMock()
        mock_engine.begin.return_value.__enter__.return_value = connection

        with patch.object(payment_app, "engine", mock_engine):
            response = payment_app.app.test_client().post(
                "/internal/payment/replicate",
                data={
                    "payment_id": 41,
                    "customer_id": 7,
                    "store_id": 1,
                    "rental_id": 9,
                    "amount": "3.50",
                    "payment_date": "2025-01-01 12:00:00",
                },
            )

        self.assertEqual(response.status_code, 200)
        statement = str(connection.execute.call_args.args[0])
        self.assertIn("INSERT INTO payment_node2", statement)

    def test_payment_write_lock_is_acquired_and_released(self):
        lock_connection = MagicMock(invalidated=False)
        lock_connection.execute.side_effect = [
            MagicMock(scalar=MagicMock(return_value=1)),
            MagicMock(scalar=MagicMock(return_value=1)),
        ]
        mock_engine = MagicMock()
        mock_engine.connect.return_value.__enter__.return_value = lock_connection

        with patch.object(payment_app, "engine", mock_engine):
            with payment_app.payment_write_lock(41):
                pass

        lock_connection.begin.assert_called_once_with()
        lock_connection.commit.assert_not_called()
        statements = [
            str(call.args[0])
            for call in lock_connection.execute.call_args_list
        ]
        self.assertIn("GET_LOCK", statements[0])
        self.assertIn("RELEASE_LOCK", statements[1])

    def test_write_operations_execute_on_connection_inside_transaction(self):
        payment_app.app.config.update(
            NODE_NUM=1,
            LOCAL_SHARED_DATABASE=True,
        )
        values = {
            "payment_id": 41,
            "customer_id": 7,
            "store_id": 1,
            "rental_id": 9,
            "amount": "3.50",
            "payment_date": datetime(2025, 1, 1, 12, 0, 0),
        }

        for operation, expected_calls in (
            ("add", 2),
            ("update", 3),
            ("delete", 3),
        ):
            with self.subTest(operation=operation):
                connection = MagicMock()
                transaction = MagicMock()
                connection.begin.return_value.__enter__.return_value = transaction
                result = MagicMock()
                result.first.return_value = SimpleNamespace(store_id=1)
                connection.execute.return_value = result

                @contextmanager
                def locked_connection(_payment_id):
                    yield connection

                with patch.object(
                    payment_app, "payment_write_lock", locked_connection
                ):
                    with patch.object(payment_app, "flush_central_replication") as flush:
                        if operation == "add":
                            payment_app.central_add_and_replicate(values)
                        elif operation == "update":
                            payment_app.central_update_and_replicate(values)
                        else:
                            payment_app.central_delete_and_replicate(41)

                self.assertEqual(connection.execute.call_count, expected_calls)
                self.assertIn("INSERT INTO replication_outbox", str(connection.execute.call_args.args[0]))
                flush.assert_called_once_with(connection, 41)
                transaction.execute.assert_not_called()


if __name__ == "__main__":
    unittest.main()
