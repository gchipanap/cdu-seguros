from pyspark import pipelines as dp
from pyspark.sql.functions import col, lit, struct, when, coalesce, expr, filter, array
from pyspark.sql.avro.functions import from_avro

SCOPE = "kafka"
SR_URL = dbutils.secrets.get(SCOPE, "schema_registry_url")
SR_AUTH = dbutils.secrets.get(SCOPE, "schema_registry_auth")

SR_OPTIONS = {
    "confluent.schema.registry.basic.auth.credentials.source": "USER_INFO",
    "confluent.schema.registry.basic.auth.user.info": SR_AUTH,
    "mode": "PERMISSIVE",
}

valid_policy = {"valid_policy_id": "policy_id IS NOT NULL",
                "valid_version": "policy_version IS NOT NULL AND policy_version > 0"}

valid_event = {"valid_anual_premium": "annual_premium  >= 0"}

@dp.view(name="policy_events_decoded")
def policy_events_decoded():
    return (
        spark.readStream.table("bronze_policy_events")
        .withColumn(
            "policy_value",
            from_avro(
                data=col("value"),
                options=SR_OPTIONS,
                subject="insurance.policy.events-value",
                schemaRegistryAddress=SR_URL,
            ),
        )
        .select("topic", "partition", "offset", "schema_id", "key","value", "policy_value")
    )

@dp.table(
    name="policy_events_parsed",
    comment="Eventos válidos, aplanados, con prima en soles.",
)
@dp.expect_all_or_fail(valid_policy)
@dp.expect_all_or_drop(valid_event)
def policy_events_parsed():
    return (
        spark.readStream.table("policy_events_decoded")
        .where("policy_value IS NOT NULL")
        .select(
            "topic", "partition", "offset",
            col("policy_value.event_id").alias("event_id"),
            col("policy_value.policy_id").alias("policy_id"),
            col("policy_value.product_code").alias("product_code"),
            col("policy_value.policy_status").alias("policy_status"),
            col("policy_value.event_type").alias("event_type"),
            col("policy_value.policy_version").alias("policy_version"),
            col("policy_value.event_time").alias("event_time"),
            (col("policy_value.annual_premium_cents").cast("decimal(18,0)") / lit(100)).cast("decimal(12,2)").alias("annual_premium"),
        )
    )

@dp.table(
    name="policy_events_quarantine",
    comment="Mensajes que no se pudieron deserializar con el esquema del registry.",
)
def policy_events_quarantine():
    return (
        spark.readStream.table("policy_events_decoded")
        .where("policy_value IS NULL")
        .select("topic", "partition", "offset", "schema_id", "key", "value")
    )

dp.create_streaming_table(
    name="policy_current",
    comment="Estado contractual vigente: una fila por poliza",
)

dp.create_auto_cdc_flow(
    target="policy_current",
    source="policy_events_parsed",
    keys=["policy_id"],
    sequence_by=struct("policy_version", "offset"),
    stored_as_scd_type=1,
    column_list=[
        "policy_id",
        "product_code",
        "policy_status",
        "annual_premium",
        "policy_version",
        "event_id",
        "event_time",
    ],
)