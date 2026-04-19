from kafka import KafkaProducer
import pandas as pd
import json
import time

print("Chargement du dataset NYC TLC...")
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
df = df.head(5000)

print(f"Dataset prêt : {len(df)} trajets à publier")

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
)

payment_map = {1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute", 5: "Unknown"}

print("\n>>> Producer démarré — publication dans topic 'taxi-trips'")
print("-" * 60)

for i, (_, row) in enumerate(df.iterrows()):
    trip = {
        "trip_id": f"TLC-2024-{i:06d}",
        "pickup_datetime":  str(row["tpep_pickup_datetime"]),
        "dropoff_datetime": str(row["tpep_dropoff_datetime"]),
        "passenger_count":  int(row["passenger_count"]),
        "trip_distance_miles": round(float(row["trip_distance"]), 2),
        "pickup_location_id":  int(row["PULocationID"]),
        "dropoff_location_id": int(row["DOLocationID"]),
        "fare_amount":   round(float(row["fare_amount"]), 2),
        "tip_amount":    round(float(row["tip_amount"]), 2),
        "total_amount":  round(float(row["total_amount"]), 2),
        "payment_type":  payment_map.get(int(row["payment_type"]), "Unknown")
    }
    producer.send('taxi-trips', value=trip)
    print(f"[{trip['trip_id']}] Zone {trip['pickup_location_id']:>3} → Zone {trip['dropoff_location_id']:>3} "
          f"| {trip['trip_distance_miles']:>5} mi | ${trip['fare_amount']:>6} | {trip['payment_type']}")
    time.sleep(0.3)

producer.flush()
producer.close()
print(f"\n>>> 5000 trajets publiés avec succès.")
