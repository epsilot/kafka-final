Apache Kafka для разработки и архитектуры

# Финальный проект

## Подготовка инфраструктуры

### Настройка и запуск второго кластера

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
