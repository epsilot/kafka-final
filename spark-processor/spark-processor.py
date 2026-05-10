import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType


jaas_config = (
    'org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="spark" '
    f'password="{os.getenv("KAFKA_PASSWORD")}";'
)

spark = (
    SparkSession.builder
    .appName("KafkaFilteredProductsToHDFSAndRecommendations")
    .master(os.getenv("SPARK_MASTER_URL"))
    .config(
        "spark.jars.packages",
        ",".join([
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4",
            "org.apache.hadoop:hadoop-client:3.4.1"
        ])
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

product_schema = StructType([
    StructField("name", StringType(), True)
])

source_df = (
    spark.read
    .format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_SOURCE_BOOTSTRAP_SERVERS"))
    .option("subscribe", os.getenv("KAFKA_IN_TOPIC"))
    .option("startingOffsets", "earliest")
    .option("endingOffsets", "latest")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("kafka.ssl.truststore.location", os.getenv("KAFKA_TRUSTSTORE_LOCATION"))
    .option("kafka.ssl.truststore.password", os.getenv("KAFKA_TRUSTSTORE_PASSWORD"))
    .option("kafka.ssl.truststore.type", os.getenv("KAFKA_TRUSTSTORE_TYPE"))
    .load()
)

raw_messages_df = source_df.selectExpr("CAST(value AS STRING) AS value")

HDFS_OUTPUT_PATH = f'hdfs://{os.getenv("HADOOP_NAMENODE")}/data/filtered_products'

(
    raw_messages_df
    .write
    .mode("overwrite")
    .text(HDFS_OUTPUT_PATH)
)

parsed_names_df = (
    raw_messages_df
    .select(from_json(col("value"), product_schema).alias("data"))
    .select(col("data.name").alias("name"))
    .where(col("name").isNotNull())
)

kafka_out_df = parsed_names_df.select(
    col("name").cast("string").alias("value")
)

(
    kafka_out_df
    .write
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        os.getenv("KAFKA_TARGET_BOOTSTRAP_SERVERS")
    )
    .option("topic", "prod.client_recommendations")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("kafka.ssl.truststore.location", os.getenv("KAFKA_TRUSTSTORE_LOCATION"))
    .option("kafka.ssl.truststore.password", os.getenv("KAFKA_TRUSTSTORE_PASSWORD"))
    .option("kafka.ssl.truststore.type", os.getenv("KAFKA_TRUSTSTORE_TYPE"))
    .save()
)

spark.stop()
