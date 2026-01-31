import json
from datetime import datetime
from kafka import KafkaProducer
import random
import time

TOPIC = "traffic-raw-json"
BOOTSTRAP_SERVER = "localhost:9092"

def json_serializer(data):
    return json.dumps(data).encode("utf-8")

producer_kaf = KafkaProducer(
    bootstrap_servers = [BOOTSTRAP_SERVER],
    value_serializer = json_serializer
)

print(f"Starte die Datengeneierung für Topic: {TOPIC} ...")

try:
    while True:
        data = {
            "sensor_id": f"SENSOR_{random.randint(1,10)}",
            "car_count": random.randint(1,5),
            "avg_speed": round(random.uniform(20.0, 60.0), 2),
            "status": random.choice(["Grren", "Yellow", "Red"]),
            "timestamp": datetime.now().strftime("%Y-%m-%d_%H:%M:%S")
        }

        print(f"Send: {data} ...")

        producer_kaf.send(TOPIC, data)
        time.sleep(5)

except KeyboardInterrupt:
    print("Erfolgreich gesendet!")

finally:
    producer_kaf.close()