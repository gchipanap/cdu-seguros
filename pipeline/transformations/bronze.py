from pyspark import pipelines as dp
from pyspark.sql.functions import  col, conv, hex, current_timestamp, expr

TOPIC = "insurance.policy.events"
SCOPE = "kafka"

def _secret(key):
    return dbutils.secrets.get(SCOPE, key)

def _ca_pem():
    return _secret("ca_pem").replace("\r\n", "\n").strip() + "\n"

@dp.table(
    name="bronze_policy_events",
    comment="Mensajes Kafka raw (value en binario Avro). Append-only.",
    table_properties={"pipelines.reset.allowed": "false"},
)
def bronze_policy_events():
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", _secret("bootstrap"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
        .option(
            "kafka.sasl.jaas.config",
            'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule required '
            f'username="{_secret("user")}" password="{_secret("password")}";',
        )
        .option("kafka.ssl.truststore.type", "PEM")
        .option("kafka.ssl.truststore.certificates", _ca_pem())
        .load()
        .select(
            "topic", 
            "partition", 
            "offset", 
            col("key").cast("string").alias("key"),
            "value",
            conv(hex(expr("substring(value, 2, 4)")), 16, 10).cast("long").alias("schema_id"),
            "timestamp",
            current_timestamp().alias("ingested_at")
        )
    )
