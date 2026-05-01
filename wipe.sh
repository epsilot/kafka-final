#!/bin/bash

docker compose down

docker volume rm final_kafka_0_0_data
docker volume rm final_kafka_0_1_data
docker volume rm final_kafka_0_2_data
docker volume rm final_kafka_1_0_data
docker volume rm final_kafka_1_1_data
docker volume rm final_kafka_1_2_data
