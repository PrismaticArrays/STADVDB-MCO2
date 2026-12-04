import json

from sqlalchemy import create_engine

from node_sync import sync_central, sync_fragment


def main():
    # Read the NODE_NUM from config
    with open("config.json", "r") as config_file:
        config = json.load(config_file)

    node_num = int(config["NODE_NUM"])

    # Connect to this node's local db
    engine = create_engine(
        config["SQLALCHEMY_DATABASE_URI"],
        pool_pre_ping=True
    )

    print("====================================")
    print(f"Starting synchronization for Node {node_num}")
    print("====================================")

    try:
        if node_num == 1:
            sync_central(engine, config)

        elif node_num == 2:
            sync_fragment(engine, config, store_id=1)

        elif node_num == 3:
            sync_fragment(engine, config, store_id=2)

        else:
            raise ValueError(
                f"Invalid NODE_NUM: {node_num}. "
                "Expected 1, 2, or 3."
            )

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()