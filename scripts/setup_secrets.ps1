databricks secrets create-scope kafka
databricks secrets put-secret kafka bootstrap            --string-value "<host:puerto SASL>"
databricks secrets put-secret kafka user                 --string-value "<usuario>"
databricks secrets put-secret kafka password             --string-value "<password>"
databricks secrets put-secret kafka schema_registry_url  --string-value "https://<host>:<puerto>"
databricks secrets put-secret kafka schema_registry_auth --string-value "<usuario>:<password>"