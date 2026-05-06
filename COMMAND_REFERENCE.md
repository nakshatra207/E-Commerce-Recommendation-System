# 📋 COMPLETE COMMAND REFERENCE

## 🎯 MAIN COMMANDS (Remember These!)

### Start Everything (One Command!)
```bash
bash SETUP_AND_RUN.sh
```
✅ Does everything automatically:
- Initializes Hadoop HDFS
- Starts NameNode & DataNode
- Starts Redis
- Prepares data
- Starts API Server (8000)
- Starts Dashboard (8080)
- Verifies all services

### Stop Everything
```bash
bash STOP_ALL.sh
```
✅ Gracefully stops all services

---

## 🌐 BROWSER ACCESS (After Running SETUP_AND_RUN.sh)

| Service | URL | What You See |
|---------|-----|--------------|
| 🏠 **Main Dashboard** | http://localhost:8080 | Recommendations UI |

| 📚 **API Docs** | http://localhost:8000/docs | Interactive API testing |
| ⚡ **Health Check** | http://localhost:8000/health | API status |

---

## 🧪 TEST COMMANDS

### Test the API
```bash
curl -X POST "http://localhost:8000/recommendations" \
  -H "Content-Type: application/json" \
  -d '{"user_id": "user_000001", "num_recommendations": 5}'
```

### Check Service Status
```bash
# See all running Java processes (Hadoop)
jps

# See all running services
ps aux | grep -E 'simple_api|simple_dashboard|namenode|datanode'

# Test connectivity to all ports
curl http://localhost:8000/health
curl http://localhost:8080
```

---

## 📊 MONITORING

### View Live Logs
```bash
# API Server logs
tail -f logs/api.log

# Dashboard logs
tail -f logs/dashboard.log

# Hadoop NameNode logs
tail -f /usr/local/hadoop/logs/*namenode*.log

# All logs
tail -f logs/api.log & tail -f logs/dashboard.log & tail -f /usr/local/hadoop/logs/*namenode*.log
```

### Check System Health
```bash
# Check Hadoop cluster
hdfs dfsadmin -report

# List HDFS files
hdfs dfs -ls /

# Check disk space
df -h

# Check memory usage
free -h
```

---

## 🔧 TROUBLESHOOTING

### Port is Already in Use?
```bash
# Find what's using the port
lsof -i :8000
lsof -i :8080

# Kill the process (replace <PID>)
kill -9 <PID>

# Restart
bash SETUP_AND_RUN.sh
```

### Hadoop Won't Start?
```bash
# Check logs
tail -f /usr/local/hadoop/logs/*namenode*.log

# Reformat HDFS (⚠️ WARNING: Deletes all HDFS data!)
$HADOOP_HOME/bin/hdfs namenode -format -force -nonInteractive

# Restart
bash SETUP_AND_RUN.sh
```

### API/Dashboard Not Responding?
```bash
# Kill the service
pkill -f simple_api.py
pkill -f simple_dashboard.py

# Check logs
tail -f logs/api.log
tail -f logs/dashboard.log

# Restart
bash SETUP_AND_RUN.sh
```

---

## ⚙️ MANUAL SERVICE CONTROL (Advanced)

### Start/Stop Individual Services

#### Hadoop NameNode
```bash
# Start
$HADOOP_HOME/bin/hdfs --daemon start namenode

# Stop
$HADOOP_HOME/bin/hdfs --daemon stop namenode
```

#### Hadoop DataNode
```bash
# Start
$HADOOP_HOME/bin/hdfs --daemon start datanode

# Stop
$HADOOP_HOME/bin/hdfs --daemon stop datanode
```

#### API Server
```bash
# Start
source recsys-env/bin/activate
python src/api/simple_api.py

# Stop (in another terminal)
pkill -f simple_api.py
```

#### Dashboard
```bash
# Start
source recsys-env/bin/activate
python monitoring/simple_dashboard.py

# Stop (in another terminal)
pkill -f simple_dashboard.py
```

#### Redis
```bash
# Start
redis-server --daemonize yes

# Stop
redis-cli shutdown

# Check status
redis-cli ping
```

---

## 📁 FILE REFERENCE

### Important Files & Locations

| File | Purpose |
|------|---------|
| `SETUP_AND_RUN.sh` | Main startup script |
| `STOP_ALL.sh` | Stop all services |
| `QUICK_START.md` | Quick reference guide |
| `STARTUP_GUIDE.sh` | Advanced startup options |
| `logs/api.log` | API Server logs |
| `logs/dashboard.log` | Dashboard logs |
| `/usr/local/hadoop` | Hadoop installation |
| `data/raw/` | Input data |
| `data/processed/` | Processed data |
| `recsys-env/` | Python virtual environment |

---

## 🚀 QUICK ALIASES (Optional)

Add these to your `~/.bashrc` or `~/.zshrc` for quick access:

```bash
# Start the recommendation system
alias start-recsys="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && bash SETUP_AND_RUN.sh"

# Stop the recommendation system
alias stop-recsys="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && bash STOP_ALL.sh"

# View API logs
alias logs-api="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && tail -f logs/api.log"

# View dashboard logs
alias logs-dash="cd /home/nakshatra/bigdata/ecommerce-recommendation-system && tail -f logs/dashboard.log"

# View Hadoop logs
alias logs-hadoop="tail -f /usr/local/hadoop/logs/*namenode*.log"

# Check system status
alias status-recsys="echo '=== Services ===' && jps && echo '' && echo '=== Ports ===' && netstat -tlnp 2>/dev/null | grep -E '8000|8080' || ss -tlnp | grep -E '8000|8080'"
```

Then reload your shell:
```bash
source ~/.bashrc  # or source ~/.zshrc
```

Now you can use:
```bash
start-recsys
stop-recsys
logs-api
status-recsys
```

---

## 📞 HELP & SUPPORT

### Common Issues

**Q: Services start but nothing appears in browser?**
A: Wait 10-15 seconds for services to fully initialize, then refresh the page.

**Q: "Address already in use" error?**
A: Another service is using the port. Stop it with `kill -9 <PID>` or restart your machine.

**Q: Hadoop won't format?**
A: Make sure `$HADOOP_HOME` is set correctly: `echo $HADOOP_HOME`

**Q: API not responding?**
A: Check if Python modules are installed: `pip install -r requirements.txt`

---

## 🎉 YOU'RE ALL SET!

Just run this one command:
```bash
bash SETUP_AND_RUN.sh
```

Everything else happens automatically! 🚀
