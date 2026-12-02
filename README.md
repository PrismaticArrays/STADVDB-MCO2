
# Running the Web App
On localhost: run webapp using flask:
```python -m flask run```

On proxmox, when updating:
1. `cd /root/STADVDB-MCO2`
2. Git pull
3. Make sure config.json is configured correctly!!
4. Install new dependencies, if necessary
5. Restart flaskapp service: `sudo systemctl restart flaskapp`
6. Check flaskapp service status: `sudo systemctl status flaskapp`
7. Check status on node's webpage:
  - hera (Node 1):   http://103.231.240.136:10133
  - artemis (Node 2):   http://103.231.240.136:10134
  - athena (Node 3):   http://103.231.240.136:10135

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
