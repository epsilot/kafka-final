import faust
import re
import os
from models import Message, BlockEvent, CensorEvent

app = faust.App(
    'messages_processor_app',
    broker=os.getenv('KAFKA_BROKERS'),
    value_serializer='json',
    topic_partitions=1
)

# ------------------------------------------
# Топики
# ------------------------------------------

messages_topic = app.topic('messages', value_type=Message)
filtered_topic = app.topic('filtered_messages', value_type=Message)
blocked_users_topic = app.topic('blocked_users', value_type=BlockEvent)

# Вспомогательный топик, который предназначен для добавления/удаления цензурируемых слов
banned_words_topic = app.topic('banned_words', value_type=CensorEvent)

# ------------------------------------------
# Таблицы для хранения данных
# ------------------------------------------

blocked_table = app.Table('blocked_users_table', default=list)
banned_words_table = app.Table('banned_words_table', default=bool)

# ------------------------------------------
# Агенты с основной логикой
# ------------------------------------------


@app.agent(blocked_users_topic)
async def process_block_events(events):
    """Выполняет блокирование/разблокирование пользователей"""
    async for event in events:
        blocked_list = blocked_table[event.user]

        if event.action == 'block' and event.blocked_user not in blocked_list:
            blocked_list.append(event.blocked_user)
            blocked_table[event.user] = blocked_list
            print(f"Пользователь {event.user} заблокировал {event.blocked_user}")

        elif event.action == 'unblock' and event.blocked_user in blocked_list:
            blocked_list.remove(event.blocked_user)
            blocked_table[event.user] = blocked_list
            print(f"Пользователь {event.user} разблокировал {event.blocked_user}")


@app.agent(banned_words_topic)
async def process_censor_events(events):
    """Добавление и удаление цензурируемых слов"""
    async for event in events:
        if event.action == 'add':
            banned_words_table[event.word.lower()] = True
            print(f"Слово '{event.word}' добавлено в фильтр")
        elif event.action == 'remove':
            del banned_words_table[event.word.lower()]
            print(f"Слово '{event.word}' удалено из фильтра")


@app.agent(messages_topic)
async def process_messages(messages):
    """
    Выполняет фильтрацию сообщений потока сообщений:
    - Сообщения от заблокированных пользователей игнорируются
    - Запрещённые слова в сообщениях заменяются
    """
    async for msg in messages:
        if msg.sender in blocked_table[msg.receiver]:
            print(f"Сообщение от {msg.sender} для {msg.receiver} заблокировано.")
            continue

        processed_text = msg.text
        for word, _ in banned_words_table.items():
            pattern = re.compile(rf'\b{re.escape(word)}\b', re.IGNORECASE)
            processed_text = pattern.sub('*' * len(word), processed_text)

        filtered_msg = Message(sender=msg.sender, receiver=msg.receiver, text=processed_text)
        await filtered_topic.send(value=filtered_msg)
        print(f"Отправлено: от {msg.sender} к {msg.receiver} | Текст: {processed_text}")


if __name__ == '__main__':
    app.main()
