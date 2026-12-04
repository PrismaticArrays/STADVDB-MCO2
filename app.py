from flask import Flask, render_template, request, redirect, url_for, flash
import json
from decimal import Decimal, InvalidOperation
from datetime import datetime
from sqlalchemy import create_engine, text
import pandas as pd
import node_startup


app = Flask(__name__)
app.secret_key = "replace-this-with-a-random-secret-key"
app.config.from_file("config.json", load=json.load)

print("==============================================")
print("Flask app starting!")
print("Node: ", app.config["NODE_NUM"])
engine = create_engine(app.config["SQLALCHEMY_DATABASE_URI"])
print("Connecting to database: ", app.config["SQLALCHEMY_DATABASE_URI"])
print("==============================================")

node_startup.main()

def get_payments():
    """Return payment rows as dictionaries for the HTML table."""
    query = text("""
        SELECT payment_id, customer_id, store_id, rental_id, amount, payment_date
        FROM payment
        ORDER BY payment_id
    """)
    with engine.connect() as conn:
        df = pd.read_sql(query, con=conn)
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

    #this query becomes:
    # WHERE field = :field
    # AND other_field = :other_field
    query = text("""
        SELECT payment_id, customer_id, store_id,
               rental_id, amount, payment_date
        FROM payment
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


@app.route("/payment/add", methods=["POST"])
def add_payment():
    try:
        values = parse_payment_form(request.form)
        with engine.begin() as conn:
            conn.execute(text("""
                INSERT INTO payment
                    (payment_id, customer_id, store_id, rental_id, amount, payment_date)
                VALUES
                    (:payment_id, :customer_id, :store_id, :rental_id, :amount, :payment_date)
            """), values)
        flash(f"Payment {values['payment_id']} was added.", "success")
    except (KeyError, ValueError, InvalidOperation) as exc:
        flash(f"Could not add payment: {exc}", "error")
    except Exception as exc:
        app.logger.exception("Add payment failed")
        flash(f"Could not add payment. Check the values and whether the payment ID already exists. ({exc})", "error")
    return redirect(url_for("start"))


@app.route("/payment/update", methods=["POST"])
def update_payment():
    try:
        values = parse_payment_form(request.form)
        with engine.begin() as conn:
            result = conn.execute(text("""
                UPDATE payment
                SET customer_id = :customer_id,
                    store_id = :store_id,
                    rental_id = :rental_id,
                    amount = :amount,
                    payment_date = :payment_date
                WHERE payment_id = :payment_id
            """), values)
        if result.rowcount == 0:
            flash(f"Payment {values['payment_id']} was not found.", "error")
        else:
            flash(f"Payment {values['payment_id']} was updated.", "success")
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
        with engine.begin() as conn:
            result = conn.execute(
                text("DELETE FROM payment WHERE payment_id = :payment_id"),
                {"payment_id": payment_id},
            )
        if result.rowcount == 0:
            flash(f"Payment {payment_id} was not found.", "error")
        else:
            flash(f"Payment {payment_id} was deleted.", "success")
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
    query = text("""
            SELECT payment_id, customer_id, store_id, rental_id, amount, payment_date
            FROM payment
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
