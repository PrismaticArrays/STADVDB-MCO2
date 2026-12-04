import json

from sqlalchemy import create_engine, text

from node_sync import sync_central, sync_fragment


def main(node_num_override=None, local_shared_database=False, node_urls=None):
    # Read the NODE_NUM from config
    with open("config.json", "r") as config_file:
        config = json.load(config_file)

    if node_urls:
        config.update(node_urls)
    node_num = int(
        node_num_override if node_num_override is not None else config["NODE_NUM"]
    )

    # Connect to this node's local db
    engine = create_engine(
        config["SQLALCHEMY_DATABASE_URI"],
        pool_pre_ping=True
    )

    print("====================================")
    print(f"Starting synchronization for Node {node_num}")
    print("====================================")

    local_tables = {
        1: "payment",
        2: "payment_node2",
        3: "payment_node3",
    }

    try:
        if local_shared_database and node_num == 1:
            print("Local Node 1 is the seeded central database; skipping startup sync.")
        elif node_num == 1:
            sync_central(engine, config)

        elif node_num in (2, 3):
            store_id = 1 if node_num == 2 else 2
            target_table = (
                local_tables[node_num] if local_shared_database else "payment"
            )
            if local_shared_database:
                with engine.begin() as connection:
                    connection.execute(
                        text(f"CREATE TABLE IF NOT EXISTS {target_table} LIKE payment")
                    )
            sync_fragment(
                engine,
                config,
                store_id=store_id,
                target_table=target_table
            )

        else:
            raise ValueError(
                f"Invalid NODE_NUM: {node_num}. "
                "Expected 1, 2, or 3."
            )

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()