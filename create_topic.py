from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from configs import kafka_config


def create_alerts_topic():
    admin_client = KafkaAdminClient(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
    )

    topic_name = "building_alerts_degreez"

    topic = NewTopic(name=topic_name, num_partitions=1, replication_factor=1)

    try:
        admin_client.create_topics(new_topics=[topic], validate_only=False)
        print(f"Топік '{topic_name}' успішно створено")
    except TopicAlreadyExistsError:
        print(f"Топік '{topic_name}' вже існує")

    print("\nСписок топіків з суфіксом '_degreez':")
    all_topics = admin_client.list_topics()
    my_topics = [topic for topic in all_topics if "degreez" in topic]
    for topic in sorted(my_topics):
        print(f"  - {topic}")

    admin_client.close()
    print("\nГотово!")


if __name__ == "__main__":
    create_alerts_topic()
