from flask import Flask, render_template, request, redirect, url_for, flash
from contextlib import contextmanager
import json
import sys
from decimal import Decimal, InvalidOperation
from datetime import datetime
from threading import Thread
from time import sleep
from uuid import UUID, uuid4

import requests
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
import pandas as pd
import node_startup
from node_sync import sync_fragment

app = Flask(__name__)
app.secret_key = "replace-this-with-a-random-secret-key"

local_node_num = None
if __name__ == "__main__" and len(sys.argv) > 1:
    if len(sys.argv) != 2 or sys.argv[1] not in {"1", "2", "3"}:
        raise SystemExit("Usage: python app.py [1|2|3]")
    local_node_num = int(sys.argv[1])

app.config.from_file("config.json", load=json.load)
app.config["LOCAL_SHARED_DATABASE"] = local_node_num is not None
if local_node_num is not None:
    app.config["NODE_NUM"] = local_node_num
    app.config["NODE1_URL"] = "http://127.0.0.1:5001"
    app.config["NODE2_URL"] = "http://127.0.0.1:5002"
    app.config["NODE3_URL"] = "http://127.0.0.1:5003"

print("==============================================")
print("Flask app starting!")
print("Node: ", app.config["NODE_NUM"])
engine = create_engine(
    app.config["SQLALCHEMY_DATABASE_URI"],
    isolation_level="READ COMMITTED",
    pool_pre_ping=True
)
print("==============================================")

FRAGMENT_NODES = {1: 2, 2: 3}
FRAGMENT_STORES = {node: store for store, node in FRAGMENT_NODES.items()}
RECOVERY_INTERVAL = 2


def payment_table():
    """Return this node's table; local nodes share one DB but not one copy."""
    if not app.config["LOCAL_SHARED_DATABASE"]:
        return "payment"
    return {
        1: "payment",
        2: "payment_node2",
        3: "payment_node3",
    }[int(app.config["NODE_NUM"])]


def node_fragment_store_id():
    """Return the store fragment visible to this node, if it is a partition."""
    return FRAGMENT_STORES.get(int(app.config["NODE_NUM"]))

def get_payments():
    """Return payment rows as dictionaries for the HTML table."""
    store_id = node_fragment_store_id()
    fragment_filter = "WHERE store_id = :store_id" if store_id is not None else ""
    query = text(f"""
        SELECT payment_id, customer_id, store_id, rental_id, amount, payment_date
        FROM {payment_table()}
        """ + fragment_filter + """
        ORDER BY payment_id
    """)
    with engine.connect() as conn:
        df = pd.read_sql(
            query,
            con=conn,
            params={"store_id": store_id} if store_id is not None else {}
        )
    return df.to_dict(orient="records")

def search_payments(form):
    """Search payment rows using only fields with entered values."""
    fields = [
        "payment_id",
        "customer_id",
        "store_id",
        "rental_id",
        "amount",
        "payment_date"
    ]

    conditions = []
    params = {}

    for field in fields:
        value = form.get(field, "").strip()

        if value:
            if field == "payment_date":
                value = datetime.fromisoformat(value.replace("T", " "))

            elif field == "amount":
                value = Decimal(value)

            else:
                value = int(value)

            conditions.append(f"{field} = :{field}")
            params[field] = value

    if not conditions:
        raise ValueError("Enter at least one field to search.")

    node_store_id = node_fragment_store_id()
    if node_store_id is not None:
        conditions.append("store_id = :node_store_id")
        params["node_store_id"] = node_store_id

    #this query becomes:
    # WHERE field = :field
    # AND other_field = :other_field
    query = text(f"""
        SELECT payment_id, customer_id, store_id,
               rental_id, amount, payment_date
        FROM {payment_table()}
        WHERE """ + " AND ".join(conditions) + """
        ORDER BY payment_id
    """)

    with engine.connect() as conn:
        result = conn.execute(query, params)
        return [dict(row._mapping) for row in result]

def parse_payment_form(form):
    """Validate and convert fields shared by Add and Update."""
    payment_id = int(form["payment_id"])
    customer_id = int(form["customer_id"])
    store_id = int(form["store_id"])
    rental_raw = form.get("rental_id", "").strip()
    rental_id = int(rental_raw) if rental_raw else None
    amount = Decimal(form["amount"])
    payment_date_raw = form["payment_date"].strip()
    payment_date = datetime.fromisoformat(payment_date_raw.replace("T", " "))

    if not 1 <= payment_id <= 65535:
        raise ValueError("payment_id must be between 1 and 65535.")
    if not 1 <= customer_id <= 65535:
        raise ValueError("customer_id must be between 1 and 65535.")
    if not 1 <= store_id <= 255:
        raise ValueError("store_id must be between 1 and 255.")
    if rental_id is not None and not 0 <= rental_id <= 2147483647:
        raise ValueError("rental_id is outside the supported range.")
    if amount < 0 or amount > Decimal("999.99"):
        raise ValueError("amount must be between 0.00 and 999.99.")

    return {
        "payment_id": payment_id,
        "customer_id": customer_id,
        "store_id": store_id,
        "rental_id": rental_id,
        "amount": amount,
        "payment_date": payment_date,
    }


@app.route("/")
def start():
    try:
        payments = get_payments()
        return render_template("index.html", payments=payments, search_active=False)
    except Exception as exc:
        app.logger.exception("Could not load payment records")
        flash(f"Could not load payment records: {exc}", "error")
        return render_template("index.html", payments=[], search_active=False)


def get_fragment_url(store_id):
    """Return the node URL that owns a store's payment fragment."""
    target_node = FRAGMENT_NODES.get(store_id)
    if target_node is None:
        raise ValueError("Invalid store_id. This system supports store_id 1 or 2.")
    return app.config[f"NODE{target_node}_URL"].rstrip("/")


def payment_payload(values):
    """Convert Python values into values that can safely be sent over HTTP."""
    payload = dict(values)
    payload["amount"] = str(payload["amount"])
    if isinstance(payload["payment_date"], datetime):
        payload["payment_date"] = payload["payment_date"].strftime("%Y-%m-%d %H:%M:%S")
    return payload

def queue_replication(connection, method, store_id, values):
    """Record an operation that must be replicated to another node."""
    connection.execute(
        text("""
            INSERT INTO replication_outbox
                (target_node, operation_type, payment_id,
                 payload_json, status)
            VALUES
                (:target_node, :operation_type, :payment_id,
                 :payload_json, 'PENDING')
        """),
        {
            "target_node": FRAGMENT_NODES[store_id],
            "operation_type": method,
            "payment_id": values["payment_id"],
            "payload_json": json.dumps(operation_payload(method, values))
        }
    )


def operation_payload(method, values):
    if method == "DELETE":
        return {"payment_id": values["payment_id"]}
    return payment_payload(values)

@contextmanager
def recovery_lock(lock_name, timeout=10):
    with engine.connect() as lock_connection:
        with lock_connection.begin():
            acquired = lock_connection.execute(
                text("SELECT GET_LOCK(:lock_name, :timeout)"),
                {"lock_name": lock_name, "timeout": timeout}
            ).scalar()
        if acquired != 1:
            raise TimeoutError(f"Could not acquire lock {lock_name}.")
        try:
            yield lock_connection
        finally:
            if not lock_connection.invalidated:
                try:
                    released = lock_connection.execute(
                        text("SELECT RELEASE_LOCK(:lock_name)"),
                        {"lock_name": lock_name}
                    ).scalar()
                    if released != 1:
                        lock_connection.invalidate()
                except SQLAlchemyError:
                    lock_connection.invalidate()
                    app.logger.exception("Could not release %s", lock_name)


def payment_write_lock(payment_id):
    """Serialize central writes and outbox delivery for this payment."""
    return recovery_lock(f"mco2-payment-{payment_id}")


def peer_response(response):
    body = response.json()
    if not isinstance(body, dict):
        raise requests.RequestException("The peer returned an invalid acknowledgment.")
    return body


def replicate_to_fragment(method, store_id, values, recovery_id=None):
    """Send one operation to its owning fragment; the receiver never rebroadcasts."""
    url = f"{get_fragment_url(store_id)}/internal/payment/replicate"
    payload = operation_payload(method, values)
    if recovery_id is None:
        response = requests.request(method, url, data=payload, timeout=10)
    else:
        response = requests.request(
            method, url, data=payload,
            headers={"X-Replication-ID": str(recovery_id)}, timeout=(1, 3),
        )
    response.raise_for_status()
    if recovery_id is not None and peer_response(response).get("success") is not True:
        raise requests.RequestException("The fragment did not acknowledge replication.")


def replay_replication(connection, payment_id, target_node):
    """Deliver this payment's pending changes to one fragment in commit order."""
    with connection.begin():
        pending = connection.execute(text("""
            SELECT id, operation_type, payload_json FROM replication_outbox
            WHERE target_node = :node AND payment_id = :payment_id AND status = 'PENDING'
            ORDER BY id
        """), {"node": target_node, "payment_id": payment_id}).all()

    for entry in pending:
        replicate_to_fragment(
            entry.operation_type, FRAGMENT_STORES[target_node], json.loads(entry.payload_json), entry.id
        )
        with connection.begin():
            connection.execute(text("""
                UPDATE replication_outbox SET status = 'COMPLETED' WHERE id = :id
            """), {"id": entry.id})


def flush_central_replication(connection, payment_id):
    replicated = True
    for target_node in FRAGMENT_NODES.values():
        try:
            replay_replication(connection, payment_id, target_node)
        except requests.RequestException:
            replicated = False
            app.logger.info("Payment %s is queued for Node %s", payment_id, target_node)
        except SQLAlchemyError:
            app.logger.exception("Could not acknowledge replication of payment %s", payment_id)
            return "REPLICATING"
    return "COMPLETED" if replicated else "REPLICATING"


def change_central_payment(connection, method, values):
    """Change the payment and enqueue all dependent fragment changes in this transaction."""
    payment_id = values["payment_id"]
    table = payment_table()
    if method != "DELETE" and values["store_id"] not in FRAGMENT_NODES:
        raise ValueError("Invalid store_id. This system supports store_id 1 or 2.")

    if method == "POST":
        connection.execute(text(f"""
            INSERT INTO {table}
                (payment_id, customer_id, store_id, rental_id, amount, payment_date)
            VALUES (:payment_id, :customer_id, :store_id, :rental_id, :amount, :payment_date)
        """), values)
        queue_replication(connection, method, values["store_id"], values)
        return

    existing = connection.execute(text(f"""
        SELECT store_id FROM {table} WHERE payment_id = :payment_id FOR UPDATE
    """), {"payment_id": payment_id}).first()
    if existing is None:
        raise ValueError(f"Payment {payment_id} was not found.")
    old_store_id = existing.store_id

    if method == "DELETE":
        connection.execute(text(f"""
            DELETE FROM {table} WHERE payment_id = :payment_id
        """), values)
        if old_store_id in FRAGMENT_NODES:
            queue_replication(connection, method, old_store_id, values)
        return

    connection.execute(text(f"""
        UPDATE {table}
        SET customer_id = :customer_id, store_id = :store_id, rental_id = :rental_id,
            amount = :amount, payment_date = :payment_date
        WHERE payment_id = :payment_id
    """), values)
    if old_store_id in FRAGMENT_NODES and old_store_id != values["store_id"]:
        queue_replication(connection, "DELETE", old_store_id, values)
    queue_replication(connection, method, values["store_id"], values)


def central_write(method, values, request_id=None):
    """Commit the payment, replication log, and optional request receipt together."""
    if int(app.config["NODE_NUM"]) != 1:
        raise RuntimeError("Payment changes must be submitted to Node 1.")

    payment_id = values["payment_id"]
    with payment_write_lock(payment_id) as connection:
        with connection.begin():
            error = None
            if request_id is None:
                change_central_payment(connection, method, values)
            else:
                error = record_forwarded_write(connection, method, values, request_id)
        if error is not None:
            raise ValueError(error)
        return flush_central_replication(connection, payment_id)


def record_forwarded_write(connection, method, values, request_id):
    payment_id = values["payment_id"]
    receipt = connection.execute(text("""
        SELECT payment_id, operation_type, error_message FROM payment_write_receipt
        WHERE request_id = :request_id
    """), {"request_id": request_id}).first()
    if receipt is not None:
        if (receipt.payment_id, receipt.operation_type) != (payment_id, method):
            raise ValueError("The request ID already belongs to another operation.")
        return receipt.error_message

    # Remember rejections as well, so a lost response cannot change the outcome on retry.
    error = None
    try:
        with connection.begin_nested():
            change_central_payment(connection, method, values)
    except ValueError as exc:
        error = str(exc)
    except IntegrityError as exc:
        if method != "POST" or exc.orig.args[0] != 1062:
            raise
        error = f"Payment {payment_id} already exists."

    connection.execute(text("""
        INSERT INTO payment_write_receipt (request_id, payment_id, operation_type, error_message)
        VALUES (:request_id, :payment_id, :method, :error)
    """), {"request_id": request_id, "payment_id": payment_id, "method": method, "error": error})
    return error


def central_add_and_replicate(values):
    return central_write("POST", values)


def central_update_and_replicate(values):
    return central_write("PUT", values)


def central_delete_and_replicate(payment_id):
    return central_write("DELETE", {"payment_id": payment_id})


def fragment_write_lock(node_id, payment_id):
    return recovery_lock(f"mco2-forward-{node_id}-{payment_id}")


def forward_pending_writes(connection, node_id, payment_id):
    with connection.begin():
        entries = connection.execute(text("""
            SELECT id, request_id, operation_type, payload_json FROM payment_write_outbox
            WHERE source_node = :node AND payment_id = :payment_id AND status = 'PENDING'
            ORDER BY id
        """), {"node": node_id, "payment_id": payment_id}).all()

    results = {}
    for entry in entries:
        response = requests.request(
            entry.operation_type,
            f"{app.config['NODE1_URL'].rstrip('/')}/internal/payment",
            data=json.loads(entry.payload_json),
            headers={"X-Payment-Request-ID": entry.request_id}, timeout=(2, 9),
        )
        if response.status_code in (400, 409):
            body = peer_response(response)
            error = body.get("error")
            if body.get("success") is not False or not isinstance(error, str):
                raise requests.RequestException("Node 1 did not confirm the rejection.")
            status = "REJECTED"
            app.logger.warning("Node 1 rejected queued payment %s: %s", payment_id, error)
        else:
            response.raise_for_status()
            if peer_response(response).get("success") is not True:
                raise requests.RequestException("Node 1 did not acknowledge the payment write.")
            error = None
            status = "COMPLETED"

        with connection.begin():
            connection.execute(text("""
                UPDATE payment_write_outbox SET status = :status, error_message = :error
                WHERE id = :id
            """), {"id": entry.id, "status": status, "error": error[:255] if error else None})
        result = "REPLICATING" if response.status_code == 202 else status
        results[entry.id] = (result, error)
    return results


def submit_payment_write(method, values):
    """Queue fragment-originated requests before contacting the central node."""
    if method not in ("POST", "PUT", "DELETE"):
        raise ValueError(f"Unsupported payment operation: {method}")
    node_id = int(app.config["NODE_NUM"])
    if node_id == 1:
        return central_write(method, values)

    payment_id = values["payment_id"]
    if method != "DELETE" and values["store_id"] not in FRAGMENT_NODES:
        raise ValueError("Invalid store_id. This system supports store_id 1 or 2.")
    with fragment_write_lock(node_id, payment_id) as connection:
        with connection.begin():
            entry_id = connection.execute(text("""
                INSERT INTO payment_write_outbox
                    (request_id, source_node, operation_type, payment_id, payload_json)
                VALUES (:request_id, :node, :method, :payment_id, :payload)
            """), {
                "request_id": str(uuid4()), "node": node_id, "method": method,
                "payment_id": payment_id, "payload": json.dumps(operation_payload(method, values)),
            }).lastrowid

        try:
            result, error = forward_pending_writes(connection, node_id, payment_id)[entry_id]
        except (requests.RequestException, SQLAlchemyError):
            app.logger.info("Payment %s is queued for Node 1", payment_id)
            return "PENDING"
        if error is not None:
            raise ValueError(error)
        return result


def flash_payment_result(result, payment_id, action):
    if result == "PENDING":
        flash(f"Payment {payment_id} is queued for Node 1. It will retry automatically.", "success")
    elif result == "REPLICATING":
        flash(f"Payment {payment_id} was {action} on Node 1. Replication is pending.", "success")
    else:
        flash(f"Payment {payment_id} was {action} on Node 1 and replicated.", "success")


@app.route("/payment/add", methods=["POST"])
def add_payment():
    try:
        values = parse_payment_form(request.form)
        result = submit_payment_write("POST", values)
        flash_payment_result(result, values["payment_id"], "added")
    except (KeyError, ValueError, InvalidOperation) as exc:
        flash(f"Could not add payment: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Add payment failed")
        flash(f"Could not add payment: {exc}", "error")
    return redirect(url_for("start"))


@app.route("/payment/update", methods=["POST"])
def update_payment():
    try:
        values = parse_payment_form(request.form)
        result = submit_payment_write("PUT", values)
        flash_payment_result(result, values["payment_id"], "updated")
    except (KeyError, ValueError, InvalidOperation) as exc:
        flash(f"Could not update payment: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Update payment failed")
        flash(f"Could not update payment: {exc}", "error")
    return redirect(url_for("start"))


@app.route("/payment/delete", methods=["POST"])
def delete_payment():
    try:
        payment_id = int(request.form["payment_id"])
        result = submit_payment_write("DELETE", {"payment_id": payment_id})
        flash_payment_result(result, payment_id, "deleted")
    except (KeyError, ValueError) as exc:
        flash(f"Could not delete payment: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Delete payment failed")
        flash(f"Could not delete payment: {exc}", "error")
    return redirect(url_for("start"))


@app.route("/payment/search", methods=["POST"])
def search_payment():
    try:
        payments = search_payments(request.form)

        flash(f"Found {len(payments)} matching payment record(s).", "success")

        return render_template(
            "index.html",
            payments=payments,
            search_active=True
        )

    except (ValueError, InvalidOperation) as exc:
        flash(f"Could not search payments: {exc}", "error")
        return render_template(
            "index.html",
            payments=get_payments(),
            search_active=False
        )

    except Exception as exc:
        app.logger.exception("Search payment failed")
        flash(f"Could not search payments: {exc}", "error")
        return render_template(
            "index.html",
            payments=get_payments(),
            search_active=False
        )


@app.route("/payment/search/clear")
def clear_search():
    return redirect(url_for("start"))


@app.route("/internal/payment", methods=["GET"])
def return_payments():
    # returns json rows of payment depending on given store_id, unless if no store_id was given, where it will return all payment rows
    store_id = request.args.get("store_id", type=int)
    node_store_id = node_fragment_store_id()
    if node_store_id is not None:
        store_id = node_store_id
    query = text(f"""
            SELECT payment_id, customer_id, store_id, rental_id, amount, payment_date
            FROM {payment_table()}
            WHERE (:store_id IS NULL OR store_id = :store_id)
            ORDER BY payment_id
    """)
    with engine.connect() as conn:
        #result = conn.execute(query, {"store_id": store_id})
        result = pd.read_sql(query, conn, params={"store_id": store_id})

    # Convert payment_date into a readable string.
    result["payment_date"] = pd.to_datetime(
        result["payment_date"]
    ).dt.strftime("%Y-%m-%d %H:%M:%S")

    return result.to_json(orient="records")  


# ============================================================
# INTERNAL WRITE / REPLICATION ENDPOINTS
# ============================================================

@app.route("/internal/payment", methods=["POST", "PUT", "DELETE"])
def internal_payment_write():
    """Accept a write on Node 1 and acknowledge its durable outcome."""
    if int(app.config["NODE_NUM"]) != 1:
        return {"success": False, "error": "Write requests must be sent to Node 1."}, 403

    try:
        request_id = request.headers.get("X-Payment-Request-ID")
        if request_id is not None:
            request_id = str(UUID(request_id))
        if request.method == "DELETE":
            values = {"payment_id": int(request.form["payment_id"])}
        else:
            values = parse_payment_form(request.form)
        result = central_write(request.method, values, request_id=request_id)

        return {
            "success": True,
            "operation": request.method,
            "payment_id": values["payment_id"],
            "replication_pending": result == "REPLICATING",
        }, 202 if result == "REPLICATING" else 200

    except (KeyError, ValueError, InvalidOperation) as exc:
        return {"success": False, "error": str(exc)}, 400
    except IntegrityError as exc:
        if request.method == "POST" and exc.orig.args[0] == 1062:
            return {"success": False, "error": "That payment already exists."}, 409
        app.logger.exception("Internal central write failed")
        return {"success": False, "error": "Could not commit the payment."}, 500
    except Exception as exc:
        app.logger.exception("Internal central write failed")
        return {"success": False, "error": str(exc)}, 500


@app.route("/internal/payment/replicate", methods=["POST", "PUT", "DELETE"])
def replicate_payment():
    """Apply each logged change once, in the same transaction as its receipt."""
    node_id = int(app.config["NODE_NUM"])
    if node_id == 1:
        return {"success": False, "error": "Replica writes must target a fragment."}, 403

    try:
        method = request.method
        recovery_id = request.headers.get("X-Replication-ID")
        if recovery_id is not None:
            recovery_id = int(recovery_id)
            if not 1 <= recovery_id <= 9223372036854775807:
                raise ValueError("Invalid replication ID.")
        if method == "DELETE":
            values = {"payment_id": int(request.form["payment_id"])}
        else:
            values = parse_payment_form(request.form)
            if values["store_id"] != node_fragment_store_id():
                raise ValueError("This payment belongs to another fragment.")

        payment_id = values["payment_id"]
        with engine.begin() as conn:
            if recovery_id is not None:
                if not fragment_is_seeded(conn, node_id):
                    return {"success": False, "error": "Fragment initialization pending."}, 503
                receipt = conn.execute(text("""
                    INSERT IGNORE INTO replication_receipt (target_node, outbox_id)
                    VALUES (:node, :id)
                """), {"node": node_id, "id": recovery_id})
                if receipt.rowcount == 0:
                    return {"success": True, "node": node_id, "operation": method,
                            "payment_id": payment_id}, 200

            if method == "DELETE":
                conn.execute(text(f"""
                    DELETE FROM {payment_table()} WHERE payment_id = :payment_id
                """), values)
            else:
                conn.execute(text(f"""
                    INSERT INTO {payment_table()}
                        (payment_id, customer_id, store_id, rental_id, amount, payment_date)
                    VALUES
                        (:payment_id, :customer_id, :store_id, :rental_id, :amount, :payment_date)
                    ON DUPLICATE KEY UPDATE
                        customer_id = VALUES(customer_id),
                        store_id = VALUES(store_id),
                        rental_id = VALUES(rental_id),
                        amount = VALUES(amount),
                        payment_date = VALUES(payment_date)
                """), values)

        return {
            "success": True,
            "node": node_id,
            "operation": method,
            "payment_id": payment_id
        }, 200

    except (KeyError, ValueError, InvalidOperation) as exc:
        return {"success": False, "error": str(exc)}, 400
    except Exception as exc:
        app.logger.exception("Local replication failed")
        return {"success": False, "error": str(exc)}, 500


def fragment_is_seeded(connection, node_id):
    return connection.execute(text("""
        SELECT node_id FROM fragment_seed WHERE node_id = :node
    """), {"node": node_id}).scalar() is not None


def seed_fragment(node_id):
    """Initialize the fragment once. Restarts replay logged changes from Node 1."""
    with engine.connect() as connection:
        if fragment_is_seeded(connection, node_id):
            return

    with recovery_lock(f"mco2-seed-{node_id}", timeout=0) as connection:
        with connection.begin():
            if fragment_is_seeded(connection, node_id):
                return
        sync_fragment(
            engine, app.config, node_fragment_store_id(),
            target_table=payment_table(), max_retries=1,
        )
        with connection.begin():
            connection.execute(text("INSERT INTO fragment_seed (node_id) VALUES (:node)"),
                               {"node": node_id})


def recover_pending_writes(node_id, target_node=None):
    if target_node is None:
        seed_fragment(node_id)
        table, node_column, peer = "payment_write_outbox", "source_node", node_id
    else:
        table, node_column, peer = "replication_outbox", "target_node", target_node

    with engine.connect() as connection:
        payment_ids = connection.execute(text(f"""
            SELECT DISTINCT payment_id FROM {table}
            WHERE {node_column} = :node AND status = 'PENDING'
            ORDER BY payment_id
        """), {"node": peer}).scalars().all()

    for payment_id in payment_ids:
        try:
            if target_node is None:
                with fragment_write_lock(node_id, payment_id) as connection:
                    forward_pending_writes(connection, node_id, payment_id)
            else:
                with payment_write_lock(payment_id) as connection:
                    replay_replication(connection, payment_id, target_node)
        except TimeoutError:
            continue
        except requests.HTTPError as exc:
            if exc.response is None or exc.response.status_code >= 500:
                raise
            app.logger.warning("Could not replay payment %s: %s", payment_id, exc)


def recovery_worker(node_id, target_node=None):
    while True:
        try:
            recover_pending_writes(node_id, target_node)
        except (ConnectionError, TimeoutError, requests.RequestException, SQLAlchemyError) as exc:
            app.logger.debug("Recovery will retry: %s", exc)
        sleep(RECOVERY_INTERVAL)


def start_recovery_workers():
    node_id = int(app.config["NODE_NUM"])
    targets = FRAGMENT_NODES.values() if node_id == 1 else (None,)
    for target_node in targets:
        Thread(target=recovery_worker, args=(node_id, target_node), daemon=True).start()


node_startup.main(
    node_num_override=local_node_num,
    local_shared_database=app.config["LOCAL_SHARED_DATABASE"],
    on_ready=start_recovery_workers,
)


if __name__ == "__main__":
    port = 5000 + local_node_num if local_node_num is not None else 5000
    app.run(host="0.0.0.0", port=port, debug=False)
