#!/bin/bash

set -euo pipefail

unset JMX_PORT
unset KAFKA_JMX_OPTS
kafka-features.sh --bootstrap-server localhost:9094 --command-config /opt/bitnami/kafka/config/client-ssl.properties describe