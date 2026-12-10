from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

SCOPE = "kafka"
SR_URL = dbutils.secrets.get(SCOPE, "schema_registry_url")
SR_AUTH = dbutils.secrets.get(SCOPE, "schema_registry_auth")

SR_OPTIONS = {
    "confluent.schema.registry.basic.auth.credentials.source": "USER_INFO",
    "confluent.schema.registry.basic.auth.user.info": SR_AUTH,
    "mode": "PERMISSIVE",
}

@dp.view(name="policy_events_decoded")
def policy_events_decoded():
    return (
        spark.readStream.table("bronze_policy_events")
        .withColumn(
            "p",
            from_avro(
                data=F.col("value"),
                options=SR_OPTIONS,
                subject="insurance.policy.events-value",
                schemaRegistryAddress=SR_URL,
            ),
        )
        .select("topic", "partition", "offset", "schema_id", "value", "p")
    )

@dp.view(name="policy_events_parsed")
def policy_events_parsed():
    return spark.readStream.table("policy_events_decoded").where("p IS NOT NULL").select("p.*")

@dp.table(
    name="policy_events_quarantine",
    comment="Mensajes que no se pudieron deserializar con el esquema del registry.",
)
def policy_events_quarantine():
    return (
        spark.readStream.table("policy_events_decoded")
        .where("p IS NULL")
        .select("topic", "partition", "offset", "schema_id", "value")
    )

dp.create_streaming_table(
    name="policy_current",
    comment="Estado contractual vigente: una fila por póliza, incluidas las canceladas.",
)

dp.create_auto_cdc_flow(
    target="policy_current",
    source="policy_events_parsed",
    keys=["policy_id"],
    sequence_by="policy_version",
    stored_as_scd_type=1,
)