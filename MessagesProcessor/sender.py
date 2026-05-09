import json
import asyncio
import faust
import os
import ssl
from models import Product

app = faust.App(
    'messages_processor_app',
    broker=f"kafka://{os.getenv('BOOTSTRAP_SERVER')}",
    value_serializer='json',
    topic_partitions=3,
    web_enabled=False,
    broker_credentials=faust.SASLCredentials(
        username='shop-api',
        password=os.getenv('SHOP_API_PWD'),
        ssl_context=ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile='/app/ca.crt'),
    ),
)

products_topic = app.topic(os.getenv('APP_STREAM_INPUT_TOPIC'), value_type=Product)


async def send_products():
    async with app:
        with open('/app/products.json', 'r', encoding='utf-8') as f:
            products_list = json.load(f)
            for product in products_list:
                await products_topic.send(value=Product(data=json.dumps(product)))
                print(f"Информация о продукте {product['name']} отправлена")

if __name__ == '__main__':
    asyncio.run(send_products())
