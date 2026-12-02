On localhost: run webapp using flask:
```python -m flask run```

On proxmox, when updating:
1. `cd /root/STADVDB-MCO2`
2. Git pull
3. Install new dependencies, if necessary (I used `apt install python3-[LIBRARY]` instead of `pip install`)
4. Restart flaskapp service: `sudo systemctl restart flaskapp`
5. Check flaskapp service status: `sudo systemctl status flaskapp`
6. Check status on node's webpage:
  - hera (Node 1):   http://103.231.240.136:10133
  - artemis (Node 2):   http://103.231.240.136:10134
  - athena (Node 3):   http://103.231.240.136:10135
