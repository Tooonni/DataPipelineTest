import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import boto3

TOPIC = "traffic-raw-json"
BOOTSTRAP_SERVER = "localhost:9092"
BUCKET_Name = "traffic-lake"

mongo_client = MongoClient("mongodb://admin:password@localhost:27017/")
db = mongo_client["city_db"]
collection_live = db["live_status"]
collection_history = db["sensor_history"]

minIO_client = boto3.client(
    "s3",
    endpoint_url = "http://localhost:9000",
    aws_access_key_id = "admin",
    aws_secret_access_key = "password"
)

consumer = KafkaConsumer(
    TOPIC,
    group_id="traffic-raw-json-consumer_1",
    bootstrap_servers=[BOOTSTRAP_SERVER],
    auto_offset_reset="earliest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print(f"Lausche auf Kafka Topic {TOPIC} ...")

try:
    for message in consumer:
        sensor_data = message.value
        sensor_id = sensor_data.get("sensor_id")
        data_timestamp = sensor_data.get("timestamp")

        collection_live.replace_one({"sensor_id": sensor_id}, sensor_data, upsert=True)
        collection_history.insert_one(sensor_data)

        print(f"{datetime.now()} Mongo: Datensätze zu Sensor {sensor_id} aktualisiert!")

        sensor_file_name = f"{sensor_id}_{data_timestamp.replace(' ', '_').replace(':', '-')}.json"
        print(sensor_data)
        sensor_data.pop("_id")
        minIO_client.put_object(
            Bucket=BUCKET_Name,
            Key = sensor_file_name,
            Body = json.dumps(sensor_data).encode("utf-8")
        )
        print(f"{datetime.now()} MinIO: Datensätze zu Sensor {sensor_id} aktualisiert!")

except KeyboardInterrupt:
    print("Consumer gestoppt!")
finally:
    mongo_client.close()