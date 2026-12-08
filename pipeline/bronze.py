from pyspark import pipelines as dp
from pyspark.sql import functions as F

TOPIC = "insurance.policy.events"

@dp.table(
    name="bronze_policy_events",
    comment="Mensajes Kafka crudos (value en binario Avro Confluent). Append-only.",
    table_properties={"pipelines.reset.allowed": "false"},  # evita un full refresh accidental
)
def bronze_policy_events():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", spark.conf.get("kafka.bootstrap"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
        .option(
            "kafka.sasl.jaas.config",
            'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required '
            f'username="{spark.conf.get("kafka.user")}" '
            f'password="{spark.conf.get("kafka.password")}";',
        )
        # CA de Aiven en formato PEM (contenido del archivo, no la ruta)
        .option("kafka.ssl.truststore.type", "PEM")
        .option("kafka.ssl.truststore.certificates", spark.conf.get("kafka.ca_pem"))
        .load()
        .select(
            "topic", "partition", "offset", "timestamp",
            F.col("key").cast("string").alias("key"),
            "value",
        )
        .withColumn(
            "schema_id",
            F.conv(F.hex(F.expr("substring(value, 2, 4)")), 16, 10).cast("long"),
        )
        .withColumn("ingested_at", F.current_timestamp())
    )