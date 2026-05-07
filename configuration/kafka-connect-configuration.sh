#!/bin/bash

set -euo pipefail


echo "=============================================================================="
echo ""
echo ""
echo "Kafka Connect configuration"
echo ""
echo ""
echo "=============================================================================="

echo ""
echo "FileStreamSink"
echo ""

curl -X POST -H "Content-Type: application/json" \
	--data '{
		"name": "file_sink_connector",
		"config": {
			"connector.class": "FileStreamSink",
			"tasks.max": "1",
			"topics": "prod.filtered_products",
			"file": "/var/lib/shared_volume/filtered_products.txt",
			"key.converter": "org.apache.kafka.connect.storage.StringConverter",
			"value.converter": "org.apache.kafka.connect.storage.StringConverter"
		}
	}' http://"$KAFKA_CONNECT"/connectors

echo ""
echo "MirrorSourceConnector"
echo ""

curl -X PUT \
-H "Content-Type: application/json" \
--data '{
  "name": "mirror2",
  "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
  "source.cluster.alias": "source",
  "sync.topic.acls.enabled": false,
  "topics": "prod.*",
  "source.cluster.bootstrap.servers": "'"$KAFKA_CONNECT_SOURCE"'",
  "target.cluster.bootstrap.servers": "'"$KAFKA_CONNECT_TARGET"'",
  "producer.override.bootstrap.servers": "'"$KAFKA_CONNECT_TARGET"'",
  "offset-syncs.topic.replication.factor": "3",
  "replication.policy.class": "org.apache.kafka.connect.mirror.IdentityReplicationPolicy",

  "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "header.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",

  "source.cluster.ssl.truststore.location":"/bitnami/kafka/config/certs/kafka.truststore.jks",
  "source.cluster.ssl.truststore.password":"'"$TRUSTSTORE_PWD"'",
  "source.cluster.ssl.truststore.type":"JKS",
  "source.cluster.security.protocol":"SASL_SSL",
  "source.cluster.sasl.mechanism":"PLAIN",
  "source.cluster.sasl.jaas.config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"kafka-connect\" password=\"'"$KAFKA_CONNECT_PWD"'\";",

  "target.cluster.ssl.truststore.location":"/bitnami/kafka/config/certs/kafka.truststore.jks",
  "target.cluster.ssl.truststore.password":"'"$TRUSTSTORE_PWD"'",
  "target.cluster.ssl.truststore.type":"JKS",
  "target.cluster.security.protocol":"SASL_SSL",
  "target.cluster.sasl.mechanism":"PLAIN",
  "target.cluster.sasl.jaas.config": "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"kafka-connect\" password=\"'"$KAFKA_CONNECT_PWD"'\";"

}' \
http://"$KAFKA_CONNECT"/connectors/mirror2/config
