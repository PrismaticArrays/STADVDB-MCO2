
# Running the Web App
On localhost: run webapp using flask:
```python -m flask run```

On proxmox, when updating:
1. `cd /root/STADVDB-MCO2`
2. Git pull
3. **_Make sure config.json is configured correctly!!!_**
4. Install new dependencies, if necessary
  - On proxmox, can't do `pip install`, instead do `apt install python3-[PACKAGE]`. You can install multiple packages at once: `apt install python3-[PACKAGE] python3-[PACKAGE]`.
  - Bulk installation of dependencies for proxmox (please update when needed!!!):
```
sudo apt install mysql-server gunicorn git nginx curl python3 python3-pip python3-flask python3-sqlalchemy python3-pymysql python3-pandas python3-requests 
```
5. Restart flaskapp service: `sudo systemctl restart flaskapp`
6. Check flaskapp service status: `sudo systemctl status flaskapp`
  - If its not active, try `python3 -m flask run` to see what the error is
7. Check status on node's webpage:
  - hera (Node 1):   http://103.231.240.136:10133
  - artemis (Node 2):   http://103.231.240.136:10134
  - athena (Node 3):   http://103.231.240.136:10135

Quick restart of flaskapp service:
```
sudo systemctl daemon-reload;
sudo systemctl reset-failed flaskapp;
sudo systemctl enable flaskapp;
sudo systemctl restart flaskapp
```

View web app logs:
```
sudo journalctl -u flaskapp -f
```

# Configuration
Open config.json and edit it before running.
On proxmox, use `nano config.json`. Make sure to save before exiting and restarting the flaskapp service.
- `NODE_NUM`: Which node the web app instance will be for:
  - 1: hera (Central Node)
  - 2: artemis (store_id = 1)
  - 3: athena (store_id = 2)
- `SQLALCHEMY_DATABASE_URI`: URI that SQLAlchemy will use to create the connection to mysql. Format is:
```
"mysql+pymysql://[username]:[password]@localhost:[port]/payment_db"
```
- Default URI for each VM's local mysql database:
```
mysql+pymysql://flask_user:password@localhost:3306/payment_db
```

# Concurrency and consistency
Node 1 is the single write coordinator in the deployed setup. Add, update, and
delete requests submitted from any node are sent to Node 1. Node 1 sets the
MySQL connection isolation level to `READ COMMITTED`, locks the payment row
while updating or deleting it, and takes a MySQL named lock for that payment
ID until replication finishes. This serializes conflicting writes to the same
payment across web workers while allowing writes to different payments to
proceed concurrently. A successful write response is returned only after the
owning fragment has acknowledged the replicated change.

If a fragment is unavailable, the central write may already have committed
when the request reports a replication error. Durable retry/recovery of that
case is not implemented by this concurrency change.

# Local shared-database test
For local concurrency tests, create and seed one MySQL `payment_db` using
`sql/payment-schema.sql` and `sql/payment-data.sql`, then set
`SQLALCHEMY_DATABASE_URI` in `config.json` to that database. The schema script
drops and recreates the database, so use it only when resetting a disposable
test database.

Run Node 1 first, then start each partition in a separate terminal from the
repository root:
```
python app.py 1
python app.py 2
python app.py 3
```

These local modes all use the same configured database, but keep separate
copies in the `payment` (Node 1), `payment_node2`, and `payment_node3` tables.
Node 2 and Node 3 create their local table and fetch their assigned fragment
from Node 1 at startup. Node 1 is available on port 5001, Node 2 on port 5002,
and Node 3 on port 5003. The partition views show Node 2's `store_id = 1`
rows and Node 3's `store_id = 2` rows. Writes from either partition app are
forwarded to Node 1 and replicated over HTTP to the owning local node, just as
in the Proxmox setup.

Without a node argument, `python app.py` uses `NODE_NUM` and the node URLs from
`config.json`, preserving the separate-database deployment configuration used
on Proxmox.
