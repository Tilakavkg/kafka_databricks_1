import dlt
from pyspark.sql.functions import col

def _kafka_jaas():
    api_key = dbutils.secrets.get("kafka_secrets", "confluent_key")
    api_secret = dbutils.secrets.get("kafka_secrets", "confluent_secret")
    return (
        "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
        f'username="{api_key}" password="{api_secret}";'
    )

@dlt.table(name="orders_bronze", comment="Raw order events from Kafka")
def orders_bronze():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", dbutils.secrets.get("kafka_secrets", "bootstrap"))
        .option("subscribe", "Orders")
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config", _kafka_jaas())
        .load()
        .select(
            col("key").cast("string").alias("key"),
            col("value").cast("string").alias("value"),
            "topic", "partition", "offset", "timestamp",
        )
    )