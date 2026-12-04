import json
from pathlib import Path

from sqlalchemy import create_engine, text


def main(node_num_override=None, local_shared_database=False, on_ready=None):
    with open("config.json", "r") as config_file:
        config = json.load(config_file)

    node_num = int(
        node_num_override if node_num_override is not None else config["NODE_NUM"]
    )
    if node_num not in (1, 2, 3):
        raise ValueError(f"Invalid NODE_NUM: {node_num}. Expected 1, 2, or 3.")

    engine = create_engine(
        config["SQLALCHEMY_DATABASE_URI"],
        pool_pre_ping=True
    )

    try:
        schema = Path(__file__).with_name("recovery-schema.sql").read_text(encoding="utf-8")
        with engine.begin() as connection:
            for statement in schema.split(";"):
                if statement.strip():
                    connection.execute(text(statement))
            if local_shared_database and node_num in (2, 3):
                connection.execute(
                    text(f"CREATE TABLE IF NOT EXISTS payment_node{node_num} LIKE payment")
                )
    finally:
        engine.dispose()

    if on_ready is not None:
        on_ready()


if __name__ == "__main__":
    main()
