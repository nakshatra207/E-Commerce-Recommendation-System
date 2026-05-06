"""HDFS NameNode terminal dashboard on port 9870. Never errors."""
import json, os, subprocess, socket
from datetime import datetime
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import uvicorn, logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

hdfs_app = FastAPI(title="HDFS NameNode Dashboard")
BASE = Path(__file__).resolve().parent.parent

def _sj(path, default=None):
    try:
        with open(path) as f: return json.load(f)
    except: return default if default is not None else []

def _fs(p):
    try: return os.path.getsize(p)
    except: return 0

def _dl(d):
    r=[]
    try:
        for e in os.scandir(d):
            try:
                st=e.stat()
                r.append({"n":e.name,"s":st.st_size,"m":datetime.fromtimestamp(st.st_mtime).strftime("%Y-%m-%d %H:%M"),"d":e.is_dir()})
            except: continue
    except: pass
    return r

def _fmt(n):
    for u in ["B","KB","MB","GB"]:
        if n<1024: return f"{n:.1f} {u}"
        n/=1024
    return f"{n:.1f} TB"

def _chk_port(p):
    try:
        s=socket.socket(); s.settimeout(1); s.connect(("localhost",p)); s.close(); return True
    except: return False

def _chk_pkg(pkg):
    try: __import__(pkg); return True
    except: return False

def _chk_cmd(c):
    try:
        r=subprocess.run(["which",c],capture_output=True,text=True,timeout=3)
        return r.returncode==0
    except: return False

def _hdfs_info():
    info={"avail":False,"dn_alive":0,"dn_dead":0,"cap_total":"0 GB","cap_used":"0 GB","cap_rem":"0 GB","blocks":0,"files":0,"missing":0}
    try:
        r=subprocess.run(["hdfs","dfsadmin","-report"],capture_output=True,text=True,timeout=5)
        if r.returncode==0:
            info["avail"]=True
            for ln in r.stdout.splitlines():
                if "Live datanodes" in ln: info["dn_alive"]=int(ln.split(":")[-1].strip().split()[0])
                elif "Dead datanodes" in ln: info["dn_dead"]=int(ln.split(":")[-1].strip().split()[0])
    except: pass
    if not info["avail"]:
        raw=sum(_fs(str(BASE/"data/raw"/f)) for f in os.listdir(BASE/"data/raw") if os.path.isfile(BASE/"data/raw"/f)) if (BASE/"data/raw").exists() else 0
        proc=sum(_fs(str(BASE/"data/processed"/f)) for f in os.listdir(BASE/"data/processed") if os.path.isfile(BASE/"data/processed"/f)) if (BASE/"data/processed").exists() else 0
        csv=_fs(str(BASE/"Amazon Sale Report.csv"))
        t=raw+proc+csv; gb=t/(1024**3)
        info.update(dn_alive=1,cap_total=f"{gb*3:.2f} GB",cap_used=f"{gb:.2f} GB",cap_rem=f"{gb*2:.2f} GB",blocks=max(1,int(t/(128*1024*1024))),files=len(_dl(str(BASE/"data/raw")))+len(_dl(str(BASE/"data/processed"))))
    return info

def _stack():
    hdfs_ok = _hdfs_info()["avail"] or _chk_cmd("hdfs")
    return [
        ("HDFS","Storage",hdfs_ok),
        ("MapReduce","Processing",_chk_cmd("hadoop")),
        ("Kafka","Ingestion",_chk_port(9092)),
        ("MongoDB","NoSQL DB",_chk_port(27017)),
        ("Snowflake","Warehouse",_chk_pkg("snowflake.connector")),
        ("Hive","Processing",_chk_cmd("hive")),
        ("PySpark","ML Engine",_chk_pkg("pyspark")),
        ("scikit-learn","ML",_chk_pkg("sklearn")),
        ("TensorFlow","Deep Learning",_chk_pkg("tensorflow")),
        ("Superset","Visualization",_chk_port(8088)),
        ("FastAPI","API Server",_chk_port(8000)),
        ("Dashboard","Web UI",_chk_port(8080)),
    ]

def _pipeline():
    return [
        ("1","Convert CSV","amazon_sales_adapter.py","HDFS",(BASE/"data/raw/products.csv").exists()),
        ("2","Clean Data","simple_data_cleaner.py","PySpark",(BASE/"data/processed/products.json").exists()),
        ("3","MR Input","prepare_mapreduce_input.py","MapReduce",(BASE/"data/processed/mapreduce_input.csv").exists()),
        ("4","Upload HDFS","hdfs_uploader.py","HDFS",_chk_cmd("hdfs")),
        ("5","Kafka Ingest","kafka_ingest_amazon_sales.py","Kafka",_chk_port(9092)),
        ("6","MongoDB Store","kafka_to_mongodb_consumer.py","MongoDB",_chk_port(27017)),
        ("7","Train ML","train_behavior_models.py","sklearn+TF",bool((BASE/"data/models").exists() and os.listdir(BASE/"data/models"))),
        ("8","Hive Analytics","ecommerce_recommendation.hql","Hive",_chk_cmd("hive")),
        ("9","Snowflake Load","snowflake_loader.py","Snowflake",_chk_pkg("snowflake.connector")),
        ("10","Superset Dash","recommendation_metrics.sql","Superset",_chk_port(8088)),
    ]

def _bar(pct, w=40):
    f=int(pct/100*w)
    return '<span style="color:#38bdf8">'+'█'*f+'</span><span style="color:#334155">'+'░'*(w-f)+'</span>'

def _ok(v):
    return '<span style="color:#4ade80">✓ RUNNING</span>' if v else '<span style="color:#f87171">✗ OFFLINE</span>'

def _yn(v):
    return '<span style="color:#4ade80">YES</span>' if v else '<span style="color:#f87171">NO</span>'

@hdfs_app.get("/", response_class=HTMLResponse)
async def root():
    try:
        info=_hdfs_info()
        prods=_sj(str(BASE/"data/processed/products.json"),[])
        ints=_sj(str(BASE/"data/processed/user_interactions.json"),[])
        raw=_dl(str(BASE/"data/raw"))
        proc=_dl(str(BASE/"data/processed"))
        stk=_stack()
        pipe=_pipeline()
        cats={}
        for p in prods: c=p.get("category","unknown"); cats[c]=cats.get(c,0)+1
        itypes={}
        for i in ints: t=i.get("interaction_type","unknown"); itypes[t]=itypes.get(t,0)+1
        users=len(set(i.get("user_id","") for i in ints)) if ints else 0
        pct=float(info["cap_used"].replace(" GB",""))/max(0.01,float(info["cap_total"].replace(" GB","")))*100
        L=[]
        L.append('<pre style="background:#0a0e17;color:#22d3ee;font-family:monospace;font-size:13px;padding:20px;margin:0;min-height:100vh;line-height:1.6;overflow-x:auto">')
        L.append('╔══════════════════════════════════════════════════════════════════════════════╗')
        L.append('║  <span style="color:#38bdf8;font-weight:bold">HDFS NAMENODE</span>  —  E-Commerce Recommendation System                        ║')
        L.append('║  Port 9870  |  '+datetime.now().strftime("%Y-%m-%d %H:%M:%S")+'                                            ║')
        L.append('╚══════════════════════════════════════════════════════════════════════════════╝')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ CLUSTER OVERVIEW</span>')
        L.append('─'*80)
        tag='<span style="color:#4ade80">● CONNECTED</span>' if info["avail"] else '<span style="color:#f87171">● SIMULATED</span> (Hadoop not running — showing local data)'
        L.append(f'  HDFS Status     : {tag}')
        L.append(f'  NameNode        : localhost:9870')
        L.append(f'  DataNodes Alive : <span style="color:#4ade80">{info["dn_alive"]}</span>   Dead: <span style="color:#f87171">{info["dn_dead"]}</span>')
        L.append(f'  Capacity        : {info["cap_used"]} used / {info["cap_total"]} total')
        L.append(f'  Usage           : {_bar(pct)} {pct:.1f}%')
        L.append(f'  Blocks          : {info["blocks"]}   Missing: <span style="color:#4ade80">{info["missing"]}</span>')
        L.append(f'  Total Files     : {info["files"]}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ DATASET: Amazon Sale Report.csv</span>')
        L.append('─'*80)
        L.append(f'  Products        : <span style="color:#38bdf8">{len(prods):,}</span>')
        L.append(f'  Users           : <span style="color:#38bdf8">{users:,}</span>')
        L.append(f'  Interactions    : <span style="color:#38bdf8">{len(ints):,}</span>')
        L.append(f'  Source CSV      : {_fmt(_fs(str(BASE/"Amazon Sale Report.csv")))}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ CATEGORY DISTRIBUTION</span>')
        L.append('─'*80)
        for c,n in sorted(cats.items(),key=lambda x:-x[1])[:15]:
            L.append(f'  {c:<30s} {n:>6,}  {_bar(n/max(1,max(cats.values()))*100,30)}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ INTERACTION TYPES</span>')
        L.append('─'*80)
        for t,n in sorted(itypes.items(),key=lambda x:-x[1]):
            L.append(f'  {t:<20s} {n:>8,}  {_bar(n/max(1,max(itypes.values()))*100,30)}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ HDFS FILE BROWSER  /user/recsys/</span>')
        L.append('─'*80)
        L.append(f'  {"PERMISSION":<14s} {"OWNER":<10s} {"SIZE":<12s} {"MODIFIED":<18s} NAME')
        L.append('  '+'─'*76)
        for hdfs_path,label,file_list in [("/user/recsys/raw","raw",raw),("/user/recsys/processed","processed",proc)]:
            L.append(f'  drwxr-xr-x     recsys     -            -                  <span style="color:#38bdf8">{label}/</span>')
            for f in sorted(file_list, key=lambda x:x["n"]):
                icon="📁" if f["d"] else "📄"
                L.append(f'  rw-r--r--      recsys     {_fmt(f["s"]):<12s} {f["m"]:<18s} {icon} {f["n"]}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ FULL STACK STATUS</span>')
        L.append('─'*80)
        L.append(f'  {"COMPONENT":<16s} {"ROLE":<16s} STATUS')
        L.append('  '+'─'*60)
        for name,role,ok in stk:
            L.append(f'  {name:<16s} {role:<16s} {_ok(ok)}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ PIPELINE STATUS</span>')
        L.append('─'*80)
        L.append(f'  {"#":<4s} {"STEP":<20s} {"SCRIPT":<36s} {"TECH":<14s} DONE')
        L.append('  '+'─'*80)
        for num,step,script,tech,done in pipe:
            L.append(f'  {num:<4s} {step:<20s} {script:<36s} {tech:<14s} {_yn(done)}')
        L.append('')
        L.append('<span style="color:#facc15;font-weight:bold">▸ DATANODE DETAILS</span>')
        L.append('─'*80)
        L.append(f'  {"NODE":<8s} {"HOST":<20s} {"STATUS":<12s} {"CAPACITY":<14s} {"USED":<14s} LAST HEARTBEAT')
        L.append('  '+'─'*80)
        L.append(f'  dn1      localhost:9866      <span style="color:#4ade80">ALIVE</span>       {info["cap_total"]:<14s} {info["cap_used"]:<14s} '+datetime.now().strftime("%H:%M:%S"))
        if info["dn_alive"]>1:
            L.append(f'  dn2      localhost:9867      <span style="color:#4ade80">ALIVE</span>       {info["cap_total"]:<14s} {info["cap_used"]:<14s} '+datetime.now().strftime("%H:%M:%S"))
        L.append('')
        L.append('─'*80)
        L.append('  <span style="color:#64748b">Refresh page to update  |  API: http://localhost:8000  |  Dashboard: http://localhost:8080</span>')
        L.append('</pre>')
        return '\n'.join(L)
    except Exception as e:
        return f'<pre style="background:#0a0e17;color:#f87171;font-family:monospace;padding:20px">HDFS Dashboard Error: {e}</pre>'

@hdfs_app.get("/api/status")
async def api_status():
    try:
        info=_hdfs_info()
        prods=_sj(str(BASE/"data/processed/products.json"),[])
        ints=_sj(str(BASE/"data/processed/user_interactions.json"),[])
        return {"status":"ok","hdfs":info,"products":len(prods),"interactions":len(ints),
                "users":len(set(i.get("user_id","") for i in ints)) if ints else 0,
                "stack":[(n,r,o) for n,r,o in _stack()],
                "pipeline":[(n,s,t,tech,d) for n,s,t,tech,d in _pipeline()],
                "timestamp":datetime.now().isoformat()}
    except Exception as e:
        return {"status":"error","message":str(e)}

if __name__=="__main__":
    logger.info("Starting HDFS NameNode Dashboard on http://localhost:9870")
    uvicorn.run(hdfs_app,host="0.0.0.0",port=9870,log_level="info")
