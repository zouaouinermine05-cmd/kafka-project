import time
import random
import os
from datetime import datetime

# ── CONFIGURATION (simule flume-taxi.conf)
LOG_SOURCE      = "logs/taxi-app.log"
HDFS_SINK       = "data/hdfs_output/app-logs"
CHANNEL_CAPACITY = 1000
BATCH_SIZE       = 10

os.makedirs("logs", exist_ok=True)
os.makedirs(HDFS_SINK, exist_ok=True)

print("=" * 60)
print("FLUME AGENT — Collecte logs taxi-app → HDFS")
print("=" * 60)
print(f"\nSource  : exec (tail -F {LOG_SOURCE})")
print(f"Channel : memory (capacity={CHANNEL_CAPACITY})")
print(f"Sink    : HDFS → {HDFS_SINK}/")
print("\n[AGENT DÉMARRÉ] Ctrl+C pour arrêter\n")
print("-" * 60)

# ── LOGGER : génère les logs (simule l'app mobile taxi)
zones    = ["Manhattan","Brooklyn","Queens","Bronx","Staten Island"]
events   = ["TRIP_STARTED","TRIP_COMPLETED","PAYMENT_PROCESSED",
            "DRIVER_ASSIGNED","GPS_UPDATE","APP_ERROR","SESSION_START"]
statuses = ["INFO","INFO","INFO","WARN","ERROR"]

def generate_log():
    return (f"{datetime.now().strftime('%Y-%m-%dT%H:%M:%S')} "
            f"[{random.choice(statuses)}] "
            f"{random.choice(events)} | "
            f"zone={random.choice(zones)} | "
            f"driver_id=DRV{random.randint(1000,9999)} | "
            f"fare=${round(random.uniform(5,80),2)}")

# ── AGENT LOOP
channel  = []
total_in = 0
total_out= 0
batch_no = 0

try:
    while True:
        # SOURCE : écrire + lire le log
        log_line = generate_log()
        with open(LOG_SOURCE, "a") as f:
            f.write(log_line + "\n")

        # CHANNEL : stocker en mémoire tampon
        channel.append(log_line)
        total_in += 1
        print(f"[SOURCE ] {log_line}")

        # SINK : vider vers HDFS par batch
        if len(channel) >= BATCH_SIZE:
            batch_no += 1
            today     = datetime.now().strftime("%Y-%m-%d")
            sink_path = f"{HDFS_SINK}/{today}/batch-{batch_no:04d}.log"
            os.makedirs(f"{HDFS_SINK}/{today}", exist_ok=True)

            with open(sink_path, "w") as f:
                f.write("\n".join(channel) + "\n")

            total_out += len(channel)
            print(f"\n[SINK   ] {len(channel)} events → {sink_path} ✓")
            print(f"[STATS  ] Reçus: {total_in} | Envoyés HDFS: {total_out} | Batches: {batch_no}\n")
            channel.clear()

        time.sleep(0.5)

except KeyboardInterrupt:
    # Vider le channel restant
    if channel:
        batch_no += 1
        today     = datetime.now().strftime("%Y-%m-%d")
        sink_path = f"{HDFS_SINK}/{today}/batch-{batch_no:04d}.log"
        os.makedirs(f"{HDFS_SINK}/{today}", exist_ok=True)
        with open(sink_path, "w") as f:
            f.write("\n".join(channel) + "\n")
        total_out += len(channel)

    print(f"\n{'='*60}")
    print(f"FLUME AGENT ARRÊTÉ")
    print(f"{'='*60}")
    print(f"Total logs collectés  : {total_in}")
    print(f"Total envoyés HDFS    : {total_out}")
    print(f"Batches écrits        : {batch_no}")
    print(f"Fichiers dans HDFS    : {HDFS_SINK}/{datetime.now().strftime('%Y-%m-%d')}/")
    print(f"{'='*60}")
    