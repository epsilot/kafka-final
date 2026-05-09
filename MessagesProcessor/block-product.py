import sys
import asyncio
import faust
import os
import ssl
from models import ForbiddenProduct

app = faust.App(
    'messages_processor_app',
    broker=f"kafka://{os.getenv('BOOTSTRAP_SERVER')}",
    value_serializer='json',
    topic_partitions=3,
    web_enabled=False,
    broker_credentials=faust.SASLCredentials(
        username='client-api',
        password=os.getenv('CLIENT_API_PWD'),
        ssl_context=ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile='/app/ca.crt'),
    ),
)

forbidden_products_topic = app.topic(os.getenv('APP_STREAM_FORBIDDEN_TOPIC'), value_type=ForbiddenProduct)


async def manage_block(name, action):
    async with app:
        await forbidden_products_topic.send(
            value=ForbiddenProduct(name=name, action=action)
        )
    print(f"Запрос отправлен: {action} -> {name}")

if __name__ == '__main__':
    if len(sys.argv) < 3:
        print("Usage: python block-product.py product-name block/unblock")
    else:
        asyncio.run(manage_block(sys.argv[1], sys.argv[2]))
