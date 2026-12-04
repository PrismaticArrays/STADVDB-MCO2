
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
