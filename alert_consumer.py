import json

from kafka import KafkaConsumer

from configs import kafka_config


def create_consumer():
    return KafkaConsumer(
        "building_alerts_degreez",
        bootstrap_servers=kafka_config["bootstrap_servers"],
        security_protocol=kafka_config["security_protocol"],
        sasl_mechanism=kafka_config["sasl_mechanism"],
        sasl_plain_username=kafka_config["username"],
        sasl_plain_password=kafka_config["password"],
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="building_alert_consumer_group",
    )


def display_alert(message):
    data = message.value

    print("=" * 80)
    print("АЛЕРТ МОНІТОРИНГУ БУДІВЛІ")
    print("-" * 80)

    window = data.get("window", {})
    print("   Часове вікно:")
    print(f"      Початок: {window.get('start', 'N/A')}")
    print(f"      Кінець:  {window.get('end', 'N/A')}")
    print()

    print("   Середні значення:")
    print(f"      Температура: {data.get('t_avg', 'N/A'):.2f}°C")
    print(f"      Вологість:   {data.get('h_avg', 'N/A'):.2f}%")
    print()

    print("   Алерт:")
    print(f"      Код:         {data.get('code', 'N/A')}")
    print(f"      Повідомлення: {data.get('message', 'N/A')}")
    print(f"      Час:         {data.get('timestamp', 'N/A')}")

    print("=" * 80)
    print()


def main():
    consumer = create_consumer()

    print("Читання з топіка: building_alerts_degreez")
    print("Очікування алертів...")
    print("=" * 80)
    print()

    try:
        for message in consumer:
            display_alert(message)

    except KeyboardInterrupt:
        print("\nКонсюмер алертів зупинено")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
