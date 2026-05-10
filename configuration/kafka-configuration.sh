#!/bin/bash

set -euo pipefail


echo "=============================================================================="
echo ""
echo ""
echo "Kafka clusters configuration"
echo ""
echo ""
echo "=============================================================================="


echo "Create topics"
echo "=============================================================================="

kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic prod.products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic prod.forbidden_products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic prod.filtered_products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic prod.client_requests --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic prod.client_recommendations --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties

kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic messages_processor_app-forbidden_products_table-changelog --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties




kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --create --topic prod.products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --create --topic prod.forbidden_products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --create --topic prod.filtered_products --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --create --topic prod.client_requests --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --create --topic prod.client_recommendations --partitions 3 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties


## Служебный топик для Schema Registry
#
#kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" --create --topic _schemas --partitions 1 --replication-factor 3 --command-config /opt/bitnami/kafka/config/client-ssl.properties


echo "Config ACL"
echo "=============================================================================="

echo "schema-registry user"

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:schema-registry \
--operation Read --operation Write --operation Describe --operation DescribeConfigs --operation Create --topic '_schemas'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:schema-registry \
--operation IdempotentWrite --cluster

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:schema-registry \
--operation ALL  --group 'schema-registry'

echo "kafka-connect user"

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Read --operation Describe --resource-pattern-type prefixed --topic 'prod.'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Create --operation Read --operation Write --operation Describe --resource-pattern-type prefixed --topic 'connect-'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Read --operation Write --operation Describe --operation Create --resource-pattern-type prefixed --topic 'mm2-'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation ALL  --group 'kafka-connect'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation ALL  --resource-pattern-type prefixed --group 'connect-'



kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Read --operation Write --operation Describe --resource-pattern-type prefixed --topic 'prod.'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Read --operation Write --operation Describe --operation Create --resource-pattern-type prefixed --topic 'mm2.'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation Create --operation Read --operation Write --operation Describe --resource-pattern-type prefixed --topic 'connect-'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation ALL  --group 'kafka-connect'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:kafka-connect \
--operation ALL  --resource-pattern-type prefixed --group 'connect-'

echo "shop-api user"

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:shop-api \
--operation Write --operation Describe --topic 'prod.products'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:shop-api \
--operation ALL --resource-pattern-type prefixed --topic 'messages_processor_app-'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:shop-api \
--operation ALL --group 'messages_processor_app'

echo "client-api user"

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation Read --operation Describe --topic 'prod.products'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation Read --operation Describe --operation Write --topic 'prod.filtered_products'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation Write --operation Describe --topic 'prod.client_requests'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation Read --operation Describe --topic 'prod.client_recommendations'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation Write --operation Read --operation Describe --topic 'prod.forbidden_products'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation ALL --resource-pattern-type prefixed --topic 'messages_processor_app-'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation ALL --group 'messages_processor_app'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:client-api \
--operation ALL --group 'client-api-consumer'

echo "spark user"

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:spark \
--operation Read --operation Describe --topic 'prod.filtered_products'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:spark \
--operation Describe --operation Write --topic 'prod.client_recommendations'

kafka-acls.sh --bootstrap-server "$BOOTSTRAP_SERVER_CLUSTER_1" --command-config /opt/bitnami/kafka/config/client-ssl.properties \
--add --allow-principal User:spark \
--operation ALL --group '*'