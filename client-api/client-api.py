import sys
import os
import json
from hdfs import InsecureClient
from confluent_kafka import Consumer


def get_recommendations():
    conf = {
        'bootstrap.servers': os.getenv('BOOTSTRAP_SERVER', ''),
        'group.id': 'client-api-consumer',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "client-api",
        "sasl.password": os.getenv('KAFKA_PASSWORD', ''),
        "ssl.ca.location": "ca.pem",
    }

    consumer = Consumer(conf)
    consumer.subscribe([os.getenv('RECOMMENDATIONS_TOPIC'),])

    try:
        while True:
            messages = consumer.consume(10, 0.1)

            if not messages:
                continue

            print(f'Прочитана пачка рекомендаций: {len(messages)}')
            for msg in messages:
                if msg.error():
                    print(f'Ошибка: {msg.error()}')
                    continue

                product_name = msg.value().decode('utf-8')

                print(f'Получена рекомендация: product_name={product_name}')
    finally:
        consumer.close()


def search_product(product_name: str):
    hdfs_client = InsecureClient(f"http://{os.getenv("HADOOP_NAMENODE")}", user="root")
    path = '/data/filtered_products'
    with hdfs_client.read(path, encoding="utf-8") as reader:
        for line in reader:
            line = line.strip()
            if not line:
                continue

            try:
                data = json.loads(line)
                actual_name = data.get("name", "")
                if product_name.lower() in actual_name.lower():
                    print(f"Найдено совпадение!: {json.dumps(data, indent=4, ensure_ascii=False)}")

            except json.JSONDecodeError:
                print(f"Ошибка декодирования строки: {line[:50]}...")


if __name__ == '__main__':
    usage_str = "Usage: python client-api.py rec|search [product_name]"
    if len(sys.argv) < 2:
        print(usage_str)
        exit(1)

    command = sys.argv[1]

    if command == 'rec':
        get_recommendations()
    elif command == 'search' and len(sys.argv) == 3:
        search_product(sys.argv[2])
    else:
        print(usage_str)
        exit(1)
