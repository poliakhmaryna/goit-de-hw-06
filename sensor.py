import argparse
from datetime import datetime, timezone
from random import randint
from time import sleep
from uuid import uuid4

from kafka import KafkaProducer

from settings import BROKER, SOURCE, encode


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int)
    parser.add_argument("--interval", type=float, default=2)
    args = parser.parse_args()
    if args.interval <= 0 or (args.count is not None and args.count < 1):
        parser.error("--interval and --count must be positive")
    sensor_id = uuid4().hex[:12]
    producer = KafkaProducer(bootstrap_servers=BROKER, value_serializer=encode, acks="all")
    try:
        sent = 0
        while args.count is None or sent < args.count:
            value = {
                "id": sensor_id,
                "temperature": randint(25, 45),
                "humidity": randint(15, 85),
                "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            }
            record = producer.send(SOURCE, key=sensor_id.encode(), value=value).get(timeout=15)
            print(f"SENT {record.topic} offset={record.offset} {encode(value).decode()}", flush=True)
            sent += 1
            if args.count is None or sent < args.count:
                sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.close()


if __name__ == "__main__":
    main()
