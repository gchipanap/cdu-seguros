# Databricks notebook source


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS mensajes, MIN(offset) AS min_offset, MAX(offset) AS max_offset
# MAGIC FROM bronze_policy_events;


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT topic, partition, offset, key, schema_id, ingested_at
# MAGIC FROM bronze_policy_events
# MAGIC ORDER BY offset;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS mensajes, COUNT(DISTINCT event_id) AS eventos_distintos
# MAGIC FROM policy_events_parsed;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT offset, event_id, policy_id, policy_version, event_type, policy_status, annual_premium
# MAGIC FROM policy_events_parsed
# MAGIC ORDER BY offset;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT policy_id, product_code, policy_status, annual_premium, policy_version, event_id, event_time
# MAGIC FROM policy_current
# MAGIC ORDER BY policy_id;


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT policy_id, COUNT(*) AS filas
# MAGIC FROM policy_current
# MAGIC GROUP BY policy_id
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS en_cuarentena FROM policy_events_quarantine;


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT s.policy_id, s.policy_version AS version_silver, m.version_max
# MAGIC FROM policy_current s
# MAGIC JOIN (SELECT policy_id, MAX(policy_version) AS version_max
# MAGIC FROM policy_events_parsed GROUP BY policy_id) m
# MAGIC ON s.policy_id = m.policy_id
# MAGIC WHERE s.policy_version <> m.version_max;


# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT schema_id, COUNT(*) AS mensajes
# MAGIC FROM bronze_policy_events
# MAGIC GROUP BY schema_id;

# COMMAND ----------
# MAGIC %sql
# MAGIC Select * from policy_current;