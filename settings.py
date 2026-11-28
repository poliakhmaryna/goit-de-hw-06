import json
import os

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
SOURCE = os.getenv("KAFKA_SOURCE_TOPIC", "building_sensors_maryna")
TARGET = os.getenv("KAFKA_ALERT_TOPIC", "alerts_maryna")


def encode(value):
    return json.dumps(value).encode("utf-8")
