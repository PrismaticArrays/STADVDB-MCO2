from flask import Flask
import json
from sqlalchemy import create_engine, text
import pandas as pd

app = Flask(__name__)
app.config.from_file("config.json", load=json.load)

print("==============================================")
print("Flask app starting!")
print("Node: ", app.config['NODE_NUM'])
engine = create_engine(app.config['SQLALCHEMY_DATABASE_URI']) # connect to the database
print("Connecting to database: ", app.config['SQLALCHEMY_DATABASE_URI'])
print("==============================================")

# EXAMPLE OF UPDATING USING sqlalchemy
#with engine.begin() as conn:
#    conn.execute(
#        text("""
#            UPDATE payment
#            SET rental_id = :rental_id
#            WHERE payment_id = :payment_id
#        """),
#        {
#            "rental_id": 77,
#            "payment_id": 1
#        }
#    )

#query = pd.read_sql("SELECT * FROM payment;", con=engine )
#print(query)

@app.route("/")
def start():
    return "<p>Hello, World!!</p>"