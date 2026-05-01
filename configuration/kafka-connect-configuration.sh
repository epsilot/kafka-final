#!/bin/bash

set -euo pipefail


echo "=============================================================================="
echo ""
echo ""
echo "Kafka Connect configuration"
echo ""
echo ""
echo "=============================================================================="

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

