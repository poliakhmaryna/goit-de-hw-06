from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from settings import BROKER, SOURCE, TARGET


def main():
    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    try:
        for name in (SOURCE, TARGET):
            try:
                admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
            except TopicAlreadyExistsError:
                pass
            print(name)
    finally:
        admin.close()


if __name__ == "__main__":
    main()
