from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

# Mismo contenido que schemas/policy_event.avsc
WRITER_SCHEMA = """
{
  "type": "record", "name": "PolicyEvent", "namespace": "pe.andes.seguros.policy",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "policy_id", "type": "string"},
    {"name": "policy_version", "type": "int"},
    {"name": "event_type", "type": {"type": "enum", "name": "EventType",
      "symbols": ["POLICY_ISSUED","POLICY_ENDORSED","POLICY_CANCELLED","POLICY_REINSTATED"]}},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "policy_status", "type": {"type": "enum", "name": "PolicyStatus",
      "symbols": ["ACTIVE","CANCELLED"]}},
    {"name": "annual_premium_cents", "type": "long"},
    {"name": "product_code", "type": {"type": "enum", "name": "ProductCode",
      "symbols": ["AUTO_FULL","AUTO_BASIC"]}}
  ]
}
"""

@dp.view(name="policy_events_parsed")
def policy_events_parsed():
    return (
        spark.readStream.table("bronze_policy_events")
        # se descartan los 5 primeros bytes: magic byte + schema id
        .withColumn("payload", from_avro(F.expr("substring(value, 6, length(value) - 5)"), WRITER_SCHEMA))
        .select("payload.*")
    )

dp.create_streaming_table(
    name="policy_current",
    comment="Estado contractual vigente: una fila por póliza, incluidas las canceladas.",
)

dp.create_auto_cdc_flow(
    target="policy_current",
    source="policy_events_parsed",
    keys=["policy_id"],
    sequence_by="policy_version",   # gana la versión más alta, no la última en llegar
    stored_as_scd_type=1,
)