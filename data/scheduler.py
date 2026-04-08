import schedule
import time
import subprocess
import shutil
import os
from datetime import datetime

def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

def run_rss():
    log("Extracting RSS...")
    subprocess.run(["python", "C:/projets/trendpulse/data/extract_rss.py"])
    # Copier dans data/input/ pour Spark Streaming
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    src = "C:/projets/trendpulse/data/rss.csv"
    dst = f"C:/projets/trendpulse/data/input/rss_{ts}.csv"
    os.makedirs("C:/projets/trendpulse/data/input", exist_ok=True)
    shutil.copy(src, dst)
    log(f"RSS delivered to Spark: rss_{ts}.csv")

def run_gdelt():
    log("Extracting GDELT...")
    subprocess.run(["python", "C:/projets/trendpulse/data/extract_gdelt.py"])
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    src = "C:/projets/trendpulse/data/gdelt.csv"
    dst = f"C:/projets/trendpulse/data/input/gdelt_{ts}.csv"
    os.makedirs("C:/projets/trendpulse/data/input", exist_ok=True)
    if os.path.exists(src):
        shutil.copy(src, dst)
        log(f"GDELT delivered to Spark: gdelt_{ts}.csv")

schedule.every(30).minutes.do(run_rss)
schedule.every(15).minutes.do(run_gdelt)

log("TrendPulse Scheduler started!")
log("RSS   : every 30 minutes")
log("GDELT : every 15 minutes")

run_rss()
run_gdelt()

while True:
    schedule.run_pending()
    time.sleep(60)