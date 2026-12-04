#this file handles syncing/fragmentation between nodes thru HTTP requests
import time
from datetime import datetime
from decimal import Decimal

import requests
from sqlalchemy import text


# Number of times to retry a connection.
MAX_RETRIES = 5

# Initial delay between retries, in seconds.
RETRY_DELAY = 5


def request_payments(node_url, store_id=None, max_retries=MAX_RETRIES):
    """
    Request payment records from another node.

    If store_id is provided, only request records
    belonging to that store.
    """

    url = f"{node_url.rstrip('/')}/internal/payment"

    params = {}

    if store_id is not None:
        params["store_id"] = store_id

    for attempt in range(1, max_retries + 1):
        try:
            print(
                f"Requesting payments from {node_url} "
                f"(attempt {attempt}/{max_retries})..."
            )

            response = requests.get(
                url,
                params=params,
                timeout=10
            )

            response.raise_for_status()

            payments = response.json()

            if not isinstance(payments, list):
                raise ValueError("Node returned an invalid response.")

            print(f"Received {len(payments)} payment records.")

            return payments

        except (requests.RequestException, ValueError) as error:
            print(f"Request failed: {error}")

            if attempt < max_retries:
                time.sleep(RETRY_DELAY * attempt)

    raise ConnectionError(
        f"Could not retrieve payments from {node_url}"
    )


def insert_missing_payments(
    engine, payments, expected_store_id=None, target_table="payment"
):
    """
    Insert payment records that do not already exist locally.

    expected_store_id:
        None = accept records from any store.
        1    = accept only store 1 records.
        2    = accept only store 2 records.
    """

    if target_table not in {"payment", "payment_node2", "payment_node3"}:
        raise ValueError(f"Unsupported payment target table: {target_table}")

    if not payments:
        print("No payment records received.")
        return 0

    insert_query = text(f"""
        INSERT INTO {target_table} (
            payment_id,
            customer_id,
            store_id,
            rental_id,
            amount,
            payment_date
        )
        VALUES (
            :payment_id,
            :customer_id,
            :store_id,
            :rental_id,
            :amount,
            :payment_date
        )
        ON DUPLICATE KEY UPDATE
            payment_id = payment_id
    """)

    inserted_count = 0

    with engine.begin() as connection:
        for payment in payments:

            # Make sure the received record has all required fields.
            required_fields = {
                "payment_id",
                "customer_id",
                "store_id",
                "rental_id",
                "amount",
                "payment_date"
            }

            if not required_fields.issubset(payment.keys()):
                raise ValueError(
                    f"Invalid payment record: {payment}"
                )

            # Validate the store fragment for Nodes 2 and 3.
            if (
                expected_store_id is not None
                and int(payment["store_id"]) != expected_store_id
            ):
                raise ValueError(
                    f"Received a record for store_id "
                    f"{payment['store_id']}, but expected "
                    f"store_id {expected_store_id}."
                )

            # Convert JSON values back into Python types.
            payment_date = payment["payment_date"]

            payment_date = payment["payment_date"]

            if payment_date is not None:
                if isinstance(payment_date, (int, float)):
                    payment_date = datetime.fromtimestamp(
                        payment_date / 1000
                    )
                else:
                    payment_date = datetime.strptime(
                        payment_date,
                        "%Y-%m-%d %H:%M:%S"
                    )

            payment_data = {
                "payment_id": int(payment["payment_id"]),
                "customer_id": int(payment["customer_id"]),
                "store_id": int(payment["store_id"]),
                "rental_id": (
                    int(payment["rental_id"])
                    if payment["rental_id"] is not None
                    else None
                ),
                "amount": Decimal(str(payment["amount"])),
                "payment_date": payment_date
            }

            result = connection.execute(
                insert_query,
                payment_data
            )

            # MySQL normally reports 1 for an inserted row.
            # A duplicate primary key performs a no-op update.
            if result.rowcount == 1:
                inserted_count += 1

    print(
        f"Inserted {inserted_count} new records. "
        f"Received {len(payments)} records in total."
    )

    return inserted_count


def sync_central(engine, config, target_table="payment"):
    """
    Node 1:
    Retrieve all payment rows from Nodes 2 and 3.
    """

    print("\nStarting central node synchronization...")

    peer_nodes = [
        config["NODE2_URL"],
        config["NODE3_URL"]
    ]

    total_inserted = 0

    for node_url in peer_nodes:
        print(f"\nSynchronizing with {node_url}")

        payments = request_payments(
            node_url=node_url,
        )

        inserted = insert_missing_payments(
            engine=engine,
            payments=payments,
            target_table=target_table
        )

        total_inserted += inserted

    print(
        f"\nCentral synchronization complete. "
        f"Total new records: {total_inserted}"
    )


def sync_fragment(engine, config, store_id, target_table="payment", max_retries=MAX_RETRIES):
    """
    Nodes 2 and 3:
    Retrieve their assigned payment fragment from Node 1.
    """

    print(
        f"\nStarting synchronization for store_id={store_id}..."
    )

    payments = request_payments(
        node_url=config["NODE1_URL"],
        store_id=store_id,
        max_retries=max_retries,
    )

    inserted = insert_missing_payments(
        engine=engine,
        payments=payments,
        expected_store_id=store_id,
        target_table=target_table
    )

    print(
        f"Synchronization for store_id={store_id} complete. "
        f"New records: {inserted}"
    )
