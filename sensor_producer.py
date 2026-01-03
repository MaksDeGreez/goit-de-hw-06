import json
import random
import time
from datetime import datetime

from kafka import KafkaProducer

from configs import kafka_config


def create_producer():
    return KafkaProducer(
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def generate_sensor_data(sensor_id):
    return {
        "sensor_id": sensor_id,
        "timestamp": datetime.now().isoformat(),
        "temperature": round(random.uniform(2, 38), 2),  # changed from 25-45
        "humidity": round(random.uniform(42, 85), 2),  # changed from 15-85
    }


def main():
    sensor_id = random.randint(1000, 9999)

    producer = create_producer()
    topic_name = "building_sensors_degreez"

    print(f"Датчик {sensor_id} запущено")
    print(f"Відправка даних у топік: {topic_name}")
    print("-" * 60)

    try:
        while True:
            data = generate_sensor_data(sensor_id)

            producer.send(topic_name, value=data)
            producer.flush()

            print(
                f"Відправлено | Датчик: {data['sensor_id']} | "
                f"Темп: {data['temperature']}°C | "
                f"Вологість: {data['humidity']}% | "
                f"Час: {data['timestamp']}"
            )

            time.sleep(2)

    except KeyboardInterrupt:
        print(f"\nДатчик {sensor_id} зупинено")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
