from kafka import KafkaConsumer
import json
from collections import defaultdict

consumer = KafkaConsumer(
    'taxi-trips',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
    group_id='taxi-analytics-group'
)

print(">>> Consumer Kafka démarré — écoute topic 'taxi-trips'")
print("-" * 60)

stats = defaultdict(int)
total_fare = 0
trip_count = 0

try:
    for message in consumer:
        trip = message.value
        total_fare += trip["total_amount"]
        trip_count += 1
        stats[trip["payment_type"]] += 1

        avg = round(total_fare / trip_count, 2)
        top_pay = max(stats, key=stats.get)

        print(f"[P{message.partition}|Off:{message.offset:>4}] "
              f"{trip['trip_id']} | "
              f"{trip['trip_distance_miles']:>5} mi | "
              f"${trip['total_amount']:>6} | "
              f"Reçus: {trip_count:>4} | "
              f"Moy: ${avg:>6} | "
              f"Top paiement: {top_pay}")

except KeyboardInterrupt:
    print(f"\n{'='*40}")
    print(f"RESUME FINAL")
    print(f"{'='*40}")
    print(f"Trajets reçus  : {trip_count}")
    print(f"Revenu total   : ${round(total_fare, 2)}")
    print(f"Tarif moyen    : ${round(total_fare/trip_count, 2) if trip_count else 0}")
    print(f"Paiements      : {dict(stats)}")
    consumer.close()