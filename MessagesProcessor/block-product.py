import sys
import os
import asyncio
import faust
from models import BlockEvent

KAFKA_BROKERS = os.getenv('KAFKA_BROKERS', 'kafka://127.0.0.1:9094')
app = faust.App('block_producer', broker=KAFKA_BROKERS, web_enabled=False, topic_partitions=1)
blocked_users_topic = app.topic('blocked_users', value_type=BlockEvent)


async def manage_block(user, blocked_user, action):
    async with app:
        await blocked_users_topic.send(
            value=BlockEvent(user=user, blocked_user=blocked_user, action=action)
        )
    print(f"Запрос отправлен: {user} -> {action} -> {blocked_user}")

if __name__ == '__main__':
    if len(sys.argv) < 4:
        print("Usage: python block.py who whom block/unblock")
    else:
        asyncio.run(manage_block(sys.argv[1], sys.argv[2], sys.argv[3]))