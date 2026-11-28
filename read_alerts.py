from contextlib import closing
import argparse

from kafka import KafkaConsumer

from settings import BROKER, TARGET


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--idle-ms", type=int, default=-1)
    args = parser.parse_args()
    options = {"consumer_timeout_ms": args.idle_ms} if args.idle_ms > 0 else {}
    with closing(KafkaConsumer(
        TARGET, bootstrap_servers=BROKER, auto_offset_reset="earliest", **options,
    )) as consumer:
        try:
            for record in consumer:
                print(f"RECEIVED {record.topic} offset={record.offset} {record.value.decode()}", flush=True)
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
