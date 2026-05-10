Apache Kafka для разработки и архитектуры

# Финальный проект

## Описание основных компонент

#### Кластер 0

_Сервисы docker-compose: kafka-0, kafka-1, kafka-2_ 

* Основной кластер, с которым взаимодействует API.
* Обмен информацией шифруется на основе TLS.
* Доступ к кластеру возможет только через SASL_PLAIN over TLS.
* Для отдельных компонент системы выданы свои ограниченные доступы через ACL.


#### Кластер 1

_Сервисы docker-compose: kafka-1-0, kafka-1-1, kafka-1-2_ 

* Вспомогательный кластер. Предназначен для резервирования данных через MirrorMaker2 и для доступа для аналитики
* Обмен информацией шифруется на основе TLS.
* Доступ к кластеру возможет только через SASL_PLAIN over TLS.
* Для отдельных компонент системы выданы свои ограниченные доступы через ACL.

#### Kafka Connect

_Сервис docker-compose: kafka-connect_

* Предназначена для сохранения отфильтрованного списка продуктов в файл
* Предназначен для выполнения копирования данных в кластер 1 по средствам MirrorMaker2

#### jmx-kafka

_Сервисы docker-compose: jmx-kafka-0-0, jmx-kafka-0-1, jmx-kafka-0-2, jmx-kafka-1-0, jmx-kafka-1-1, jmx-kafka-1-2_

* Предназначены для экспорта метрик работы брокеров в формат Prometheus

#### Мониторинг

_Сервисы docker-compose: prometheus, grafana

* Предназначены для сбора метрик и отображения дашбордов

#### kafka-configuration

_Сервис docker-compose: kafka-configuration_

* Стартовая настройка кластера
* Выполняет создание требуемых топиков
* Выполняет настройку ACL

#### kafka-connect-configuration

_Сервис docker-compose: kafka-connect-configuration_

* Выполняет настройку Kafka Connect
* Создаёт коннектор FileStreamSink
* Создаёт коннектор MirrorSourceConnector

#### Фильтрация списка продуктов

_Сервис docker-compose: products-filter_

* Фильтрация передаваемых в систему продуктов на основе списка запрещённых продуктов
* Реализовано на основе Kafka Stream
* Используется библиотека python faust
* Информация о заблокированных продуктах передаётся в топик prod.forbidden_products

#### Hadoop/Spark

_Сервисы docker-compose: hadoop-namenode, hadoop-datanode-1, spark-master, spark-worker-1, spark-worker-2_

* Предназначен для хранения данных в HDFS
* Выполняет аналитику на данных

## Запуск и тестирование

1. Генерируем идентификатор кластера
```shell
kafka-storage.sh random-uuid
T121AmrrS2K0XF9rOdl2uQ
```

2. Генерируем недостающие сертификаты для второго кластера Kafka

```shell
# Генерируем запросы
openssl req -new -newkey rsa:2048 -keyout private/kafka-1-0.key -out certreqs/kafka-1-0.csr -config config/kafka-brokers/kafka-1-0.cnf -nodes
openssl req -new -newkey rsa:2048 -keyout private/kafka-1-1.key -out certreqs/kafka-1-1.csr -config config/kafka-brokers/kafka-1-1.cnf -nodes
openssl req -new -newkey rsa:2048 -keyout private/kafka-1-2.key -out certreqs/kafka-1-2.csr -config config/kafka-brokers/kafka-1-2.cnf -nodes

# Подписываем сертификаты
openssl x509 -req -days 3650 -in certreqs/kafka-1-0.csr -CA certsdb/ca.crt -CAkey private/ca.key -CAcreateserial -out certsdb/kafka-1-0.crt -extfile config/kafka-brokers/kafka-1-0.cnf -extensions v3_req
openssl x509 -req -days 3650 -in certreqs/kafka-1-1.csr -CA certsdb/ca.crt -CAkey private/ca.key -CAcreateserial -out certsdb/kafka-1-1.crt -extfile config/kafka-brokers/kafka-1-1.cnf -extensions v3_req
openssl x509 -req -days 3650 -in certreqs/kafka-1-2.csr -CA certsdb/ca.crt -CAkey private/ca.key -CAcreateserial -out certsdb/kafka-1-2.crt -extfile config/kafka-brokers/kafka-1-2.cnf -extensions v3_req

# Упаковываем ключи и сертификаты в pkcs12
openssl pkcs12 -export -in certsdb/kafka-1-0.crt -inkey private/kafka-1-0.key -chain -CAfile private/ca.pem -name kafka-1-0 -out private/kafka-1-0.p12 -password pass:your-password
openssl pkcs12 -export -in certsdb/kafka-1-1.crt -inkey private/kafka-1-1.key -chain -CAfile private/ca.pem -name kafka-1-1 -out private/kafka-1-1.p12 -password pass:your-password
openssl pkcs12 -export -in certsdb/kafka-1-2.crt -inkey private/kafka-1-2.key -chain -CAfile private/ca.pem -name kafka-1-2 -out private/kafka-1-2.p12 -password pass:your-password

# Создаём keystore
keytool -importkeystore -deststorepass your-password -destkeystore private/kafka-1-0.keystore.jks -srckeystore private/kafka-1-0.p12 -deststoretype JKS -srcstoretype PKCS12 -noprompt -srcstorepass your-password
keytool -importkeystore -deststorepass your-password -destkeystore private/kafka-1-1.keystore.jks -srckeystore private/kafka-1-1.p12 -deststoretype JKS -srcstoretype PKCS12 -noprompt -srcstorepass your-password
keytool -importkeystore -deststorepass your-password -destkeystore private/kafka-1-2.keystore.jks -srckeystore private/kafka-1-2.p12 -deststoretype JKS -srcstoretype PKCS12 -noprompt -srcstorepass your-password
```

3. Запускаем инфраструктуру

```shell
sudo docker compose up -d
```

4. Добавляем продукт в список запрещённых
```shell
sudo docker compose -f docker-compose-app.yml run --rm block-product forbid-product-name block

Запрос отправлен: block -> forbid-product-name
```

В логах products-filter видим:
```shell
products-filter  | [2026-05-08 20:29:11,541] [1] [WARNING] Продукт forbid-product-name добавлен в список запрещённых 
```

5. Отправляем информацию о продуктах
```shell
sudo docker compose -f docker-compose-app.yml run --rm send-products
Информация о продукте Умные часы XYZ отправлена
Информация о продукте forbid-product-name отправлена
Информация о продукте Умные часы REW отправлена
```

В логах products-filter видим:
```shell
products-filter  | [2026-05-08 20:29:41,704] [1] [WARNING] Информация о продукте Умные часы REW добавлена. 
products-filter  | [2026-05-08 20:29:41,704] [1] [WARNING] Информация о продукте Умные часы XYZ добавлена. 
products-filter  | [2026-05-08 20:29:41,705] [1] [WARNING] Продукт forbid-product-name находится в списке запрещённых - пропускаем. 
```

В файле выгрузке видим только отфильтрованные продукты
```shell
cat shared_files/filtered_products.txt | wc -l 
       2

cat shared_files/filtered_products.txt | jq
{
  "data": "{\"product_id\": \"345677\", \"name\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b REW\", \"description\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b \\u0441 \\u0444\\u0443\\u043d\\u043a\\u0446\\u0438\\u0435\\u0439 \\u043c\\u043e\\u043d\\u0438\\u0442\\u043e\\u0440\\u0438\\u043d\\u0433\\u0430 \\u0437\\u0434\\u043e\\u0440\\u043e\\u0432\\u044c\\u044f, GPS \\u0438 \\u0443\\u0432\\u0435\\u0434\\u043e\\u043c\\u043b\\u0435\\u043d\\u0438\\u044f\\u043c\\u0438.\", \"price\": {\"amount\": 4999.99, \"currency\": \"RUB\"}, \"category\": \"\\u042d\\u043b\\u0435\\u043a\\u0442\\u0440\\u043e\\u043d\\u0438\\u043a\\u0430\", \"brand\": \"XYZ\", \"stock\": {\"available\": 150, \"reserved\": 20}, \"sku\": \"XYZ-345677\", \"tags\": [\"\\u0443\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b\", \"\\u0433\\u0430\\u0434\\u0436\\u0435\\u0442\\u044b\", \"\\u0442\\u0435\\u0445\\u043d\\u043e\\u043b\\u043e\\u0433\\u0438\\u0438\"], \"images\": [{\"url\": \"https://example.com/images/product1.jpg\", \"alt\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b XYZ - \\u0432\\u0438\\u0434 \\u0441\\u043f\\u0435\\u0440\\u0435\\u0434\\u0438\"}, {\"url\": \"https://example.com/images/product1_side.jpg\", \"alt\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b XYZ - \\u0432\\u0438\\u0434 \\u0441\\u0431\\u043e\\u043a\\u0443\"}], \"specifications\": {\"weight\": \"50g\", \"dimensions\": \"42mm x 36mm x 10mm\", \"battery_life\": \"24 hours\", \"water_resistance\": \"IP68\"}, \"created_at\": \"2023-10-01T12:00:00Z\", \"updated_at\": \"2023-10-10T15:30:00Z\", \"index\": \"products\", \"store_id\": \"store_001\"}",
  "__faust": {
    "ns": "models.Product"
  }
}
{
  "data": "{\"product_id\": \"12345\", \"name\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b XYZ\", \"description\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b \\u0441 \\u0444\\u0443\\u043d\\u043a\\u0446\\u0438\\u0435\\u0439 \\u043c\\u043e\\u043d\\u0438\\u0442\\u043e\\u0440\\u0438\\u043d\\u0433\\u0430 \\u0437\\u0434\\u043e\\u0440\\u043e\\u0432\\u044c\\u044f, GPS \\u0438 \\u0443\\u0432\\u0435\\u0434\\u043e\\u043c\\u043b\\u0435\\u043d\\u0438\\u044f\\u043c\\u0438.\", \"price\": {\"amount\": 4999.99, \"currency\": \"RUB\"}, \"category\": \"\\u042d\\u043b\\u0435\\u043a\\u0442\\u0440\\u043e\\u043d\\u0438\\u043a\\u0430\", \"brand\": \"XYZ\", \"stock\": {\"available\": 150, \"reserved\": 20}, \"sku\": \"XYZ-12345\", \"tags\": [\"\\u0443\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b\", \"\\u0433\\u0430\\u0434\\u0436\\u0435\\u0442\\u044b\", \"\\u0442\\u0435\\u0445\\u043d\\u043e\\u043b\\u043e\\u0433\\u0438\\u0438\"], \"images\": [{\"url\": \"https://example.com/images/product1.jpg\", \"alt\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b XYZ - \\u0432\\u0438\\u0434 \\u0441\\u043f\\u0435\\u0440\\u0435\\u0434\\u0438\"}, {\"url\": \"https://example.com/images/product1_side.jpg\", \"alt\": \"\\u0423\\u043c\\u043d\\u044b\\u0435 \\u0447\\u0430\\u0441\\u044b XYZ - \\u0432\\u0438\\u0434 \\u0441\\u0431\\u043e\\u043a\\u0443\"}], \"specifications\": {\"weight\": \"50g\", \"dimensions\": \"42mm x 36mm x 10mm\", \"battery_life\": \"24 hours\", \"water_resistance\": \"IP68\"}, \"created_at\": \"2023-10-01T12:00:00Z\", \"updated_at\": \"2023-10-10T15:30:00Z\", \"index\": \"products\", \"store_id\": \"store_001\"}",
  "__faust": {
    "ns": "models.Product"
  }
}
```


6. Запускаем spark скрипт для сохранения данных в HDFS и "формирования" рекомендаций

```shell
sudo docker compose -f docker-compose-app.yml run --rm spark-processor
```

7. Выполним поиск по названию продукта
```shell
sudo docker compose -f docker-compose-app.yml run --rm client-api search XYZ

Найдено совпадение!: {
    "product_id": "12345",
    "name": "Умные часы XYZ",
    "description": "Умные часы с функцией мониторинга здоровья, GPS и уведомлениями.",
    "price": {
        "amount": 4999.99,
        "currency": "RUB"
    },
    "category": "Электроника",
    "brand": "XYZ",
    "stock": {
        "available": 150,
        "reserved": 20
    },
    "sku": "XYZ-12345",
    "tags": [
        "умные часы",
        "гаджеты",
        "технологии"
    ],
    "images": [
        {
            "url": "https://example.com/images/product1.jpg",
            "alt": "Умные часы XYZ - вид спереди"
        },
        {
            "url": "https://example.com/images/product1_side.jpg",
            "alt": "Умные часы XYZ - вид сбоку"
        }
    ],
    "specifications": {
        "weight": "50g",
        "dimensions": "42mm x 36mm x 10mm",
        "battery_life": "24 hours",
        "water_resistance": "IP68"
    },
    "created_at": "2023-10-01T12:00:00Z",
    "updated_at": "2023-10-10T15:30:00Z",
    "index": "products",
    "store_id": "store_001"
}
```

8. Получим список рекомендованных продуктов

```shell
sudo docker compose -f docker-compose-app.yml run --rm client-api rec

Прочитана пачка рекомендаций: 2
Получена рекомендация: product_name=Умные часы REW
Получена рекомендация: product_name=Умные часы XYZ
```

9. Проверяем, что в grafana видно метрики
![1.png](img/1.png)
![2.png](img/2.png)
![3.png](img/3.png)