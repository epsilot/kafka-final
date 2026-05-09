import faust
import os
import ssl
import json
from models import Product, ForbiddenProduct

app = faust.App(
    'messages_processor_app',
    broker=f"kafka://{os.getenv('BOOTSTRAP_SERVER')}",
    value_serializer='json',
    topic_partitions=3,
    broker_credentials=faust.SASLCredentials(
        username='client-api',
        password=os.getenv('CLIENT_API_PWD'),
        ssl_context=ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile='/app/ca.crt'),
    ),
)

# ------------------------------------------
# Топики
# ------------------------------------------

products_topic = app.topic(os.getenv('APP_STREAM_INPUT_TOPIC'), value_type=Product)
filtered_topic = app.topic(os.getenv('APP_STREAM_OUTPUT_TOPIC'), value_type=Product)
forbidden_products_topic = app.topic(os.getenv('APP_STREAM_FORBIDDEN_TOPIC'), value_type=ForbiddenProduct)

forbidden_products_table = app.Table('forbidden_products_table', default=bool, partitions=3)

# ------------------------------------------
# Агенты с основной логикой
# ------------------------------------------


@app.agent(forbidden_products_topic)
async def process_block_events(events):
    """Выполняет блокирование/разблокирование продуктов"""
    async for event in events:
        if event.action == 'block':
            forbidden_products_table[event.name] = True
            print(f"Продукт {event.name} добавлен в список запрещённых")

        elif event.action == 'unblock':
            del forbidden_products_table[event.name]
            print(f"Продукт {event.name} исключён из списка запрещённых")


@app.agent(products_topic)
async def process_messages(products):
    """Выполняет фильтрацию сообщений о продуктах"""
    async for product in products:
        product_data = json.loads(product.data)
        if product_data['name'] in forbidden_products_table:
            print(f"Продукт {product_data['name']} находится в списке запрещённых - пропускаем.")
            continue

        await filtered_topic.send(value=product)
        print(f"Информация о продукте {product_data['name']} добавлена.")


if __name__ == '__main__':
    app.main()
