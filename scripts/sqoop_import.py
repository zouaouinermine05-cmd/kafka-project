import pandas as pd
from sqlalchemy import create_engine, text

# ── 1. CHARGER LE PARQUET (source réelle TLC)
print("=" * 60)
print("SQOOP SIMULATION — Import SGBDR → HDFS (SQLite → CSV)")
print("=" * 60)

print("\n[1/4] Chargement du dataset NYC TLC...")
df = pd.read_parquet("data/yellow_tripdata_2024-01.parquet")
cols = [
    "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance",
    "PULocationID", "DOLocationID",
    "fare_amount", "tip_amount", "total_amount",
    "payment_type"
]
df = df[cols].dropna()
df = df[df["fare_amount"] > 0]
df = df[df["trip_distance"] > 0]
df = df.head(10000)
print(f"    {len(df)} trajets chargés.")

# ── 2. INJECTER DANS SQLITE (= SGBDR source)
print("\n[2/4] Injection dans SQLite (simule MySQL/PostgreSQL)...")
engine = create_engine("sqlite:///data/taxi_db.sqlite")
df.to_sql("yellow_trips", engine, if_exists="replace", index=False)
print("    Table 'yellow_trips' créée dans taxi_db.sqlite ✓")

# ── 3. SQOOP IMPORT : SGBDR → HDFS (SQLite → CSV)
print("\n[3/4] SQOOP IMPORT — Lecture depuis SQLite...")
with engine.connect() as conn:
    result = conn.execute(text("""
        SELECT 
            PULocationID,
            DOLocationID,
            COUNT(*)           AS total_trips,
            ROUND(AVG(trip_distance), 2) AS avg_distance_mi,
            ROUND(AVG(fare_amount), 2)   AS avg_fare,
            ROUND(SUM(total_amount), 2)  AS total_revenue
        FROM yellow_trips
        GROUP BY PULocationID, DOLocationID
        ORDER BY total_trips DESC
        LIMIT 20
    """))
    rows = result.fetchall()

print("    Top 20 trajets les plus fréquents :")
print(f"    {'PU Zone':>8} {'DO Zone':>8} {'Trips':>8} {'Avg Dist':>10} {'Avg Fare':>10} {'Revenue':>12}")
print("    " + "-" * 62)
for row in rows:
    print(f"    {row[0]:>8} {row[1]:>8} {row[2]:>8} {row[3]:>10} ${row[4]:>9} ${row[5]:>11}")

# ── 4. SQOOP EXPORT : HDFS → SGBDR (CSV → SQLite)
print("\n[4/4] SQOOP EXPORT — Écriture résultats vers SQLite...")
import os
os.makedirs("data/hdfs_output", exist_ok=True)

df_result = pd.DataFrame(rows, columns=[
    "PULocationID", "DOLocationID",
    "total_trips", "avg_distance_mi",
    "avg_fare", "total_revenue"
])
df_result.to_csv("data/hdfs_output/trip_stats.csv", index=False)
df_result.to_sql("trip_stats", engine, if_exists="replace", index=False)

print("    Export CSV  → data/hdfs_output/trip_stats.csv ✓")
print("    Export SQL  → table 'trip_stats' dans taxi_db.sqlite ✓")
print("\n" + "=" * 60)
print("SQOOP TERMINÉ — Import & Export réussis ✓")
print("=" * 60)
