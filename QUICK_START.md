# 🚀 Quick Start Guide - E-Commerce Recommendation System

## The ONE Command You Need

**To start everything:**
```bash
bash SETUP_AND_RUN.sh
```

**To stop everything:**
```bash
bash STOP_ALL.sh
```

That's it! 🎉

---

## What Happens When You Run `bash SETUP_AND_RUN.sh`

1. ✅ **Activates** the Python virtual environment
2. ✅ **Sets up** Hadoop HDFS (formats if needed)
3. ✅ **Starts** Hadoop NameNode & DataNode
4. ✅ **Starts** Redis cache
5. ✅ **Prepares** data files
6. ✅ **Starts** API Server (port 8000)
7. ✅ **Starts** Dashboard (port 8080)
8. ✅ **Verifies** all services are running

---

## 🌐 Access Everything in Your Browser

Once the script completes, open these URLs:

| Service | URL | Purpose |
|---------|-----|---------|

| **Recommendation UI** | http://localhost:8080 | View recommendations |
| **API Documentation** | http://localhost:8000/docs | Interactive API docs |
| **API Endpoint** | http://localhost:8000 | Direct API access |

---

## 🧪 Quick Test

Test the API with this command:

```bash
curl -X POST "http://localhost:8000/recommendations" \
  -H "Content-Type: application/json" \
  -d '{"user_id": "user_000001", "num_recommendations": 5}'
```

---

## 📋 View Logs

Check what's happening:

```bash
# API logs
tail -f logs/api.log

# Dashboard logs
tail -f logs/dashboard.log

# Hadoop logs
tail -f /usr/local/hadoop/logs/*.log
```

---

## 🔧 Troubleshooting

### Port Already in Use?
```bash
# Find what's using the port
lsof -i :9870
lsof -i :8000
lsof -i :8080

# Kill the process
kill -9 <PID>

# Then restart
bash SETUP_AND_RUN.sh
```

### Hadoop Not Starting?
```bash
# Check logs
tail -f /usr/local/hadoop/logs/hadoop-*-namenode-*.log

# Reformat HDFS (careful - deletes data!)
$HADOOP_HOME/bin/hdfs namenode -format -force -nonInteractive
bash SETUP_AND_RUN.sh
```

### API Not Responding?
```bash
# Check if it's running
ps aux | grep simple_api.py

# View API logs
tail -f logs/api.log

# Restart
pkill -f simple_api.py
bash SETUP_AND_RUN.sh
```

---

## 🎯 Full Service List

| Service | Port | Status Check |
|---------|------|--------------|
| Hadoop NameNode (Web UI) | 9870 | `curl http://localhost:9870` |
| Hadoop HDFS | 9000 | `jps` (look for NameNode) |
| API Server | 8000 | `curl http://localhost:8000/health` |
| Dashboard | 8080 | `curl http://localhost:8080` |
| Redis (optional) | 6379 | `redis-cli ping` |

---

## 📝 No More Errors!

These scripts ensure:
- ✅ HDFS is properly initialized
- ✅ All ports are correctly configured
- ✅ Services start in the right order
- ✅ Health checks verify everything works
- ✅ Clear error messages if something fails

---

## 🚀 Next Steps

1. Run `bash SETUP_AND_RUN.sh`
2. Wait for the completion message
3. Open http://localhost:8080 in your browser
4. Start using the recommendation system!

---

## Need to Run Again?

If you restart your system or want to restart the services:

```bash
# Stop everything
bash STOP_ALL.sh

# Wait a moment
sleep 5

# Start everything again
bash SETUP_AND_RUN.sh
```

---

**Questions or issues?** Check the logs or refer to [SETUP_GUIDE.md](docs/SETUP_GUIDE.md)
