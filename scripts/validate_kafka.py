from confluent_kafka import Consumer, TopicPartition

TOPIC = "insurance.policy.events"

KAFKA_BOOTSTRAP = dbutils.secrets.get("kafka", "bootstrap")
KAFKA_USER = dbutils.secrets.get("kafka", "user")
KAFKA_PASSWORD = dbutils.secrets.get("kafka", "password")
CA_PEM = dbutils.secrets.get("kafka", "ca_pem")

consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "SCRAM-SHA-256",
    "sasl.username": KAFKA_USER,
    "sasl.password": KAFKA_PASSWORD,
    "ssl.ca.pem": CA_PEM,
    "group.id": "verificador",
})

low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC, 0), timeout=10)
print(f"offsets: {low} a {high} -> {high - low} mensajes")
consumer.close()