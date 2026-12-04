from flask import Flask, render_template, request, redirect, url_for, flash
from contextlib import contextmanager
import json
import sys
from decimal import Decimal, InvalidOperation
from datetime import datetime

import requests
from sqlalchemy import create_engine, text
import pandas as pd
import node_startup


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
print("Connecting to database: ", app.config["SQLALCHEMY_DATABASE_URI"])
print("==============================================")

if app.config["LOCAL_SHARED_DATABASE"]:
    node_startup.main(
        node_num_override=local_node_num,
        local_shared_database=True,
        node_urls={
            "NODE1_URL": app.config["NODE1_URL"],
            "NODE2_URL": app.config["NODE2_URL"],
            "NODE3_URL": app.config["NODE3_URL"],
        },
    )
else:
    node_startup.main()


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
    return {2: 1, 3: 2}.get(int(app.config["NODE_NUM"]))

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
    if store_id == 1:
        return app.config["NODE2_URL"]
    if store_id == 2:
        return app.config["NODE3_URL"]
    raise ValueError("Invalid store_id. This system supports store_id 1 or 2.")


def payment_payload(values):
    """Convert Python values into values that can safely be sent over HTTP."""
    payload = dict(values)
    payload["amount"] = str(payload["amount"])
    payload["payment_date"] = payload["payment_date"].strftime("%Y-%m-%d %H:%M:%S")
    return payload


@contextmanager
def payment_write_lock(payment_id):
    """Serialize writes to one payment across all app workers on the central DB."""
    lock_name = f"mco2-payment-{payment_id}"
    with engine.connect() as lock_connection:
        acquired = lock_connection.execute(
            text("SELECT GET_LOCK(:lock_name, :timeout)"),
            {"lock_name": lock_name, "timeout": 10}
        ).scalar()
        if acquired != 1:
            raise TimeoutError(
                f"Could not acquire the write lock for payment {payment_id}."
            )
        lock_connection.commit()
        try:
            yield lock_connection
        finally:
            released = lock_connection.execute(
                text("SELECT RELEASE_LOCK(:lock_name)"),
                {"lock_name": lock_name}
            ).scalar()
            if released != 1:
                raise RuntimeError(
                    f"Could not release the write lock for payment {payment_id}."
                )


def replicate_to_fragment(method, store_id, values):
    """Send one operation to its owning fragment; the receiver never rebroadcasts."""
    url = f"{get_fragment_url(store_id)}/internal/payment/replicate"
    payload = payment_payload(values) if method != "DELETE" else {
        "payment_id": values["payment_id"]
    }
    response = requests.request(method, url, data=payload, timeout=10)
    response.raise_for_status()


def central_add_and_replicate(values):
    """Insert on Node 1 first, then replicate to the owning fragment."""
    if int(app.config["NODE_NUM"]) != 1:
        raise RuntimeError("Payment changes must be submitted to Node 1.")

    with payment_write_lock(values["payment_id"]) as lock_connection:
        with lock_connection.begin():
            lock_connection.execute(text(f"""
                INSERT INTO {payment_table()}
                    (payment_id, customer_id, store_id, rental_id, amount, payment_date)
                VALUES
                    (:payment_id, :customer_id, :store_id, :rental_id, :amount, :payment_date)
            """), values)

        replicate_to_fragment("POST", values["store_id"], values)


def central_update_and_replicate(values):
    """Update Node 1 and keep the correct fragment synchronized, including store moves."""
    if int(app.config["NODE_NUM"]) != 1:
        raise RuntimeError("Payment changes must be submitted to Node 1.")

    with payment_write_lock(values["payment_id"]) as lock_connection:
        with lock_connection.begin():
            existing = lock_connection.execute(text(f"""
                SELECT store_id FROM {payment_table()}
                WHERE payment_id = :payment_id
                FOR UPDATE
            """), {"payment_id": values["payment_id"]}).first()
            if existing is None:
                raise ValueError(f"Payment {values['payment_id']} was not found.")
            old_store_id = int(existing.store_id)

            lock_connection.execute(text(f"""
                UPDATE {payment_table()}
                SET customer_id = :customer_id,
                    store_id = :store_id,
                    rental_id = :rental_id,
                    amount = :amount,
                    payment_date = :payment_date
                WHERE payment_id = :payment_id
            """), values)

        new_store_id = values["store_id"]
        if old_store_id != new_store_id:
            # Remove the old copy, then create/update the copy in the new fragment.
            replicate_to_fragment("DELETE", old_store_id, values)
            replicate_to_fragment("POST", new_store_id, values)
        else:
            replicate_to_fragment("PUT", new_store_id, values)


def central_delete_and_replicate(payment_id):
    """Delete from Node 1 and then delete the corresponding fragment copy."""
    if int(app.config["NODE_NUM"]) != 1:
        raise RuntimeError("Payment changes must be submitted to Node 1.")

    with payment_write_lock(payment_id) as lock_connection:
        with lock_connection.begin():
            existing = lock_connection.execute(text(f"""
                SELECT store_id FROM {payment_table()}
                WHERE payment_id = :payment_id
                FOR UPDATE
            """), {"payment_id": payment_id}).first()
            if existing is None:
                raise ValueError(f"Payment {payment_id} was not found.")
            store_id = int(existing.store_id)
            lock_connection.execute(text(f"""
                DELETE FROM {payment_table()} WHERE payment_id = :payment_id
            """), {"payment_id": payment_id})

        replicate_to_fragment("DELETE", store_id, {"payment_id": payment_id})


def submit_payment_write(method, values):
    """Route every web-app write through Node 1, the sole write coordinator."""
    if int(app.config["NODE_NUM"]) == 1:
        if method == "POST":
            central_add_and_replicate(values)
        elif method == "PUT":
            central_update_and_replicate(values)
        elif method == "DELETE":
            central_delete_and_replicate(values["payment_id"])
        else:
            raise ValueError(f"Unsupported payment operation: {method}")
        return

    payload = (
        {"payment_id": values["payment_id"]}
        if method == "DELETE"
        else payment_payload(values)
    )
    response = requests.request(
        method,
        f"{app.config['NODE1_URL'].rstrip('/')}/internal/payment",
        data=payload,
        timeout=10
    )
    response.raise_for_status()


@app.route("/payment/add", methods=["POST"])
def add_payment():
    try:
        values = parse_payment_form(request.form)
        submit_payment_write("POST", values)
        flash(f"Payment {values['payment_id']} was added on Node 1 and replicated.", "success")
    except (KeyError, ValueError, InvalidOperation) as exc:
        flash(f"Could not add payment: {exc}", "error")
    except requests.RequestException as exc:
        app.logger.exception("Payment was added centrally but fragment replication failed")
        flash(f"Payment may be saved on Node 1, but replication failed: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Add payment failed")
        flash(f"Could not add payment: {exc}", "error")
    return redirect(url_for("start"))


@app.route("/payment/update", methods=["POST"])
def update_payment():
    try:
        values = parse_payment_form(request.form)
        submit_payment_write("PUT", values)
        flash(f"Payment {values['payment_id']} was updated and replicated.", "success")
    except (KeyError, ValueError, InvalidOperation) as exc:
        flash(f"Could not update payment: {exc}", "error")
    except requests.RequestException as exc:
        app.logger.exception("Payment was updated centrally but fragment replication failed")
        flash(f"Payment may be updated on Node 1, but replication failed: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Update payment failed")
        flash(f"Could not update payment: {exc}", "error")
    return redirect(url_for("start"))


@app.route("/payment/delete", methods=["POST"])
def delete_payment():
    try:
        payment_id = int(request.form["payment_id"])
        submit_payment_write("DELETE", {"payment_id": payment_id})
        flash(f"Payment {payment_id} was deleted and replicated.", "success")
    except (KeyError, ValueError) as exc:
        flash(f"Could not delete payment: {exc}", "error")
    except requests.RequestException as exc:
        app.logger.exception("Payment was deleted centrally but fragment deletion failed")
        flash(f"Payment may be deleted on Node 1, but replication failed: {exc}", "error")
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
    """Central write endpoint. Writes locally on Node 1, then forwards once."""
    if int(app.config["NODE_NUM"]) != 1:
        return {"success": False, "error": "Write requests must be sent to Node 1."}, 403

    try:
        if request.method == "DELETE":
            payment_id = int(request.form["payment_id"])
            central_delete_and_replicate(payment_id)
            return {"success": True, "operation": "DELETE", "payment_id": payment_id}, 200

        values = parse_payment_form(request.form)
        if request.method == "POST":
            central_add_and_replicate(values)
        else:
            central_update_and_replicate(values)

        return {
            "success": True,
            "operation": request.method,
            "payment_id": values["payment_id"]
        }, 200

    except (KeyError, ValueError, InvalidOperation) as exc:
        return {"success": False, "error": str(exc)}, 400
    except requests.RequestException as exc:
        app.logger.exception("Central write succeeded but fragment forwarding failed")
        return {"success": False, "error": "Fragment forwarding failed", "details": str(exc)}, 502
    except Exception as exc:
        app.logger.exception("Internal central write failed")
        return {"success": False, "error": str(exc)}, 500


@app.route("/internal/payment/replicate", methods=["POST", "PUT", "DELETE"])
def replicate_payment():
    """Apply a replicated operation locally. This endpoint NEVER forwards it."""
    try:
        method = request.method

        if method == "DELETE":
            payment_id = int(request.form["payment_id"])
            with engine.begin() as conn:
                conn.execute(text(f"""
                    DELETE FROM {payment_table()} WHERE payment_id = :payment_id
                """), {"payment_id": payment_id})
        else:
            values = parse_payment_form(request.form)
            # Upsert makes repeated delivery safe for POST and PUT replication.
            with engine.begin() as conn:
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
            payment_id = values["payment_id"]

        return {
            "success": True,
            "node": int(app.config["NODE_NUM"]),
            "operation": method,
            "payment_id": payment_id
        }, 200

    except (KeyError, ValueError, InvalidOperation) as exc:
        return {"success": False, "error": str(exc)}, 400
    except Exception as exc:
        app.logger.exception("Local replication failed")
        return {"success": False, "error": str(exc)}, 500




if __name__ == "__main__":
    port = 5000 + local_node_num if local_node_num is not None else 5000
    app.run(host="0.0.0.0", port=port, debug=False)
