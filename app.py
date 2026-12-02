from flask import Flask

app = Flask(__name__)

print("Hello world!")

@app.route("/")
def hello_world():
    return "<p>Hello, World!!</p>"