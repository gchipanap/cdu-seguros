# Andes Seguros: estado vigente de pólizas con Kafka + Lakeflow (LSDP)

Pipeline de streaming que mantiene el **estado contractual actual** de cada póliza vehicular, la **prima anual pactada** y el **evento que sustenta ambos datos**. El resultado se mantiene correcto ante mensajes atrasados, reenvíos y reinicios del consumidor.

```
producer.py ──Avro──► Kafka (Aiven) ──► Bronze ──► policy_events_parsed ──► AUTO CDC ──► policy_current
     │                    ▲                │                                  (sequence_by = policy_version, offset)
     └──► Karapace ◄──────┴── schema_id ───┴──► policy_events_quarantine
```

## Estructura del repositorio

```
├── databricks.yml                     # Bundle (DAB)
├── resources/pipeline.yml      # Definición del pipeline LSDP
├── resources/setup_views.yml      # Definición de job que crea vista de Usuario
├── pipeline/transformations/
│   ├── bronze.py                      # Kafka -> Bronze (binario crudo)
│   └── silver.py                      # Decodificación, reglas, AUTO CDC -> policy_current
├── producer/
│   ├── producer.py                    # Productor Avro (--batch 1|2|3)
│   └── requirements.txt
│   └── set_env_producer.ps1           # Plantilla de variables del productor (setear valores propios)
├── schemas/          
│   ├── policy_event.avsc              # Esquema Avro del evento
│   └── user_view.sql                  # Vista de consulta para la asesora (opcional)
├── scripts/
│   ├── queries.py                     # Consultas de comprobación
│   ├── setup_secrets.ps1              # Creación del secret scope (setear valores propios)
│   └── verificar_kafka.py             # Conteo de offsets directamente en Kafka
├── certs/                             # Aquí va ca.pem
└── README.md
```

---

## 1. Seteo del ambiente

### 1.1 Requisitos

- Python 3.8+ y PowerShell (Windows).
- Cuenta en **Aiven** (Kafka plan gratuito) y en **Databricks Free Edition**.
- **Databricks CLI** reciente.

### 1.2 Productor

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r producer/requirements.txt
```

Completar los valores en `set_env_producer.ps1`y cárgalo con **dot-sourcing** (punto, espacio y ruta):

```powershell
. .\producer\set_env_producer.ps1
```

Variables que usa el productor:

| Variable | Contenido |
|---|---|
| `KAFKA_BOOTSTRAP` | `host:puerto` de Kafka con autenticación **SASL** |
| `SCHEMA_REGISTRY_URL` | `https://host:puerto` de Karapace, **sin** usuario ni contraseña en la URL |
| `SCHEMA_REGISTRY_AUTH` | `usuario:contraseña` |

Guarda el **CA certificate** de Aiven en `certs/ca.pem`.

### 1.3 Databricks CLI

```powershell
databricks auth login --host https://<tu-workspace>.cloud.databricks.com
databricks current-user me
```

Pon la URL del workspace en `workspace.host` de `databricks.yml`.

### 1.4 Secret scope `kafka`

Se crea el scope "kafka" una sola vez.

```powershell
databricks secrets create-scope kafka
databricks secrets put-secret kafka bootstrap            --string-value "<host>:<puerto SASL>"
databricks secrets put-secret kafka user                 --string-value "<usuario>"
databricks secrets put-secret kafka password             --string-value "<password>"
databricks secrets put-secret kafka schema_registry_url  --string-value "https://<host>:<puerto karapace>"
databricks secrets put-secret kafka schema_registry_auth --string-value "<usuario>:<password>"
```

El CA tiene varias líneas, y pasarlo con `--string-value` desde PowerShell suele alterar los saltos de línea (error `No matching CERTIFICATE entries in PEM file`). Puede cargarse en una celda en un notebook o con JSON.

Verifica sin exponer valores:

```powershell
databricks secrets list-secrets kafka
```

### 1.5 Vista de consulta para la asesora (opcional)

`policy_current` ya cumple con el contrato del reto (7 columnas). Para consultarla únicamente con los campos que requiere el usuario, el pipeline incluye `pipeline/schemas/user_view.sql`, que se crea cuando se ejecuta el job con el bundle: (luego el deploy completo)

```
powershell
databricks bundle run setup_views -t dev     
```

---

## 2. Configuración de Aiven

1. Crea un servicio **Aiven for Apache Kafka** con el plan **Free**.
2. Activa **Karapace schema registry** en el servicio.
3. Método de autenticación: **SASL** (`SCRAM-SHA-256`). Anota el **puerto SASL**, que es distinto del puerto de certificados de cliente. Si usas el equivocado, el broker cierra la conexión (`SSL connection closed by peer`).
4. Descarga el **CA certificate** (`ca.pem`).
5. Crea el tópico **`insurance.policy.events`** con **1 partición**.
6. Anota el host y puerto de **Karapace** (distintos de los de Kafka) y el usuario/contraseña.
7. El subject del esquema es `insurance.policy.events-value`. Lo registra el `AvroSerializer` la primera vez que se publica.

### Cómo el consumidor identifica el esquema de escritura

El valor usa el formato Avro de Confluent:

| Bytes | Contenido |
|---|---|
| 0 | Magic byte (`0x00`) |
| 1 a 4 | **Schema ID** (entero de 4 bytes, big-endian) |
| 5 en adelante | Payload Avro binario |

El esquema no viaja en cada mensaje, solo su ID. 
Bronze extrae ese ID a la columna `schema_id` (bytes 2 a 5 en la numeración 1-based de Spark SQL: `conv(hex(substring(value, 2, 4)), 16, 10)`). 
En Silver, `from_avro` con `subject` y `schemaRegistryAddress` resuelve en Karapace el esquema de escritura correspondiente al ID del mensaje, de modo que **no hay un esquema pegado en el código**. Se admiten todos los mensajes con `"mode": "PERMISSIVE"`. Los mensajes que no se pueden decodificar van a `policy_events_quarantine`.

---

## 3. Despliegue y ejecución

### 3.1 Desplegar el pipeline (DAB)

```powershell
databricks bundle validate
databricks bundle deploy -t dev
```

### 3.2 Ejecutar el pipeline

Cada ejecución (**Start**) es un update en modo *Triggered*: procesa solo lo nuevo desde el checkpoint.

```powershell
databricks bundle run policy_pipeline -t dev
```

### 3.3 Publicar las tandas desde el productor

```powershell
py producer/producer.py --batch 1   # E101-A, E101-C, E202-A, E202-B   -> offsets 0 a 3
py producer/producer.py --batch 2   # E101-B, E101-C, E202-C           -> offsets 4 a 6
py producer/producer.py --batch 3   # republicación de la tanda 2      -> offsets 7 a 9
```

Usa `policy_id` como clave del mensaje y serializa el valor en Avro con el esquema de `schemas/policy_event.avsc`.

### 3.4 Reconstruir Silver desde Bronze

```powershell
databricks bundle run policy_pipeline -t dev --full-refresh policy_current
```

### 3.5 Qué no hacer

- **No usar `--full-refresh-all`**: borra Bronze y su checkpoint de Kafka. Bronze lo protege con `pipelines.reset.allowed = false`.
- **No recrear el tópico** sin vaciar también tablas y checkpoints; si no, aparece `KAFKA_DATA_LOSS.PARTITION_OFFSET_CHANGED`.

---

## 4. Implementación del LSDP

| Objeto | Tipo | Qué hace |
|---|---|---|
| `bronze_policy_events` | Streaming table | Lee Kafka y guarda **cada mensaje** tal como llegó: `topic`, `partition`, `offset`, `timestamp`, `key`, `value` (binario), `schema_id`, `ingested_at`. Sin lógica de negocio |
| `policy_events_decoded` | Vista | Aplica `from_avro` con Karapace sobre `value` y deja el resultado en `policy_value` |
| `policy_events_parsed` | Streaming table | Aplana el Avro, convierte la prima de céntimos a soles (`decimal(12,2)`) y aplica expectativas de calidad |
| `policy_events_quarantine` | Streaming table | Mensajes cuyo `policy_value` es nulo (no deserializables), con topic, partition, offset, `schema_id` y el binario original |
| `policy_current` | Streaming table (destino de AUTO CDC) | Una fila por póliza: producto, estado, prima, versión, `event_id` y `event_time` del evento que determina esa versión |

### Bronze: valor en binario

Bronze guarda el `value` **sin deserializar**:

- Es una copia fiel del mensaje y la ingesta no depende de Karapace ni del esquema, por lo que ningún mensaje se pierde aunque no se pueda deserializar.
- Si cambia la lógica de negocio (por ejemplo, la conversión a soles) o se detecta un error en Silver, se reconstruye sin volver a Kafka, que tiene retención limitada.
- `topic`, `partition` y `offset` permiten señalar qué mensaje originó cada fila de Silver.

### Silver: `policy_current`

`policy_current` se declara con `create_streaming_table` porque no es el resultado de una consulta con *append*, sino el destino de un flow **AUTO CDC** que hace *upsert*:

```python
dp.create_auto_cdc_flow(
    target="policy_current",
    source="policy_events_parsed",
    keys=["policy_id"],
    sequence_by=struct("policy_version", "offset"),
    stored_as_scd_type=1,
    column_list=["policy_id", "product_code", "policy_status",
                 "annual_premium", "policy_version", "event_id", "event_time"],
)
```

### Expectativas de calidad (`policy_events_parsed`)

| Regla | Modo | Motivo |
|---|---|---|
| `policy_id IS NOT NULL` | `expect_or_fail` | Es la clave del upsert |
| `policy_version IS NOT NULL AND policy_version > 0` | `expect_or_fail` | Es el `sequence_by`; el contrato exige un entero positivo |
| `annual_premium >= 0` | `expect_or_drop` | Una prima negativa es un error de origen |

`fail` para lo que corrompería el estado
`drop` para datos mal formados de un evento concreto

---

## 5. Decisión de arquitectura, eventos tardíos y reprocesos

### Decisión de arquitectura

Arquitectura medallón con Lakeflow Spark Declarative Pipelines, desplegada con Databricks Asset Bundles. LSDP gestiona los checkpoints, el orden de ejecución y los reintentos.
Bronze es histórico y fiel a los mensajes que envia el productor.
Silver es una función determinista de Bronze. Silver se puede recalcular desde Bronze en cualquier momento y da siempre el mismo resultado.
AUTO CDC SD1 expresa de forma declarativa la regla de negocio.

### El problema del caso

La póliza cancelada reapareció activa porque el sistema aplicó el último mensaje **recibido**, y el endoso anterior (versión 2) llegó después de la cancelación (versión 3). El orden de llegada no es el orden contractual.

### Cómo se maneja

- **Criterio de orden: `policy_version`**, no el orden de llegada, no el offset y no `event_time`. En POL-202 la cancelación y la rehabilitación comparten `event_time`, así que no desempata.
- **Eventos tardíos:** AUTO CDC con `sequence_by=struct("policy_version", "offset")` ignora un evento con versión menor que la ya aplicada. E101-B (v2) llegando después de E101-C (v3) no modifica nada. Además, en caso se envien 2 mensajes con el mismo nro de version para una póliza, se considera el offset para distinguir la "version válidad"
- **Reenvíos:** un mensaje con la misma versión y el mismo contenido (E101-C) deja la fila igual. Bronze sí lo conserva, lo que da trazabilidad: 10 mensajes, 6 eventos distintos.
- **Reinicios:** el checkpoint gestionado por el pipeline guarda el progreso de Kafka. Un nuevo update sin mensajes nuevos retoma desde el último offset y escribe 0 registros.
- **Reprocesos:** `--full-refresh policy_current` vacía solo Silver, reinicia su checkpoint y la reconstruye leyendo todo Bronze. Bronze y Kafka no se tocan, y el resultado es idéntico.
- **Mensajes inválidos:** si no se pueden decodificar, van a cuarentena; si violan reglas de negocio, `expect_or_drop` los descarta y quedan contados en las métricas del pipeline.

### Limitaciones conocidas

- Los eventos descartados por `expect_or_drop` no se guardan.
- El esquema se resuelve contra Karapace al planificar cada update.

---

## 6. Prueba del caso de uso

Empieza con el **tópico y las tablas vacías**. Un solo run por paso y captura Bronze y Silver antes de continuar.

### 6.0 Verificación previa

```
py queries/verificar_kafka.py     # debe decir: offsets: 0 a 0 -> 0 mensajes
```

```sql
SELECT COUNT(*) FROM bronze_policy_events;      -- 0
SELECT COUNT(*) FROM policy_events_parsed;      -- 0
SELECT COUNT(*) FROM policy_events_quarantine;  -- 0
SELECT COUNT(*) FROM policy_current;            -- 0
```

### 6.1 Secuencia

```powershell
# Paso 1: primera tanda
py producer/producer.py --batch 1                 # offsets 0 a 3
databricks bundle run policy_pipeline -t dev      # Bronze 4

# Paso 2: segunda tanda
py producer/producer.py --batch 2                 # offsets 4 a 6
databricks bundle run policy_pipeline -t dev      # Bronze 7

# Paso 3: reinicio del consumidor, sin publicar mensajes
databricks bundle run policy_pipeline -t dev      # Bronze 7, el update escribe 0 registros

# Paso 4: republicación de la segunda tanda
py producer/producer.py --batch 3                 # offsets 7 a 9
databricks bundle run policy_pipeline -t dev      # Bronze 10
```

Demostración extra de reconstrucción (después del paso 4):

```powershell
databricks bundle run policy_pipeline -t dev --full-refresh policy_current
```

### 6.2 Resultados esperados

| Paso | Kafka (`verificar_kafka.py`) | Bronze (filas / offset máx.) | Silver |
|---|---|---|---|
| 1 | `0 a 4` | 4 / 3 | POL-101 v3 CANCELLED; POL-202 v2 CANCELLED |
| 2 | `0 a 7` | 7 / 6 | POL-101 v3 CANCELLED 1350.00 (E101-C); POL-202 v3 ACTIVE 950.00 (E202-C) |
| 3 | `0 a 7` | 7 / 6 (update con 0 registros) | Sin cambios |
| 4 | `0 a 10` | 10 / 9, 6 eventos distintos | Igual que en el paso 2 |

Resultado final en `policy_current`:

| policy_id | product_code | policy_status | annual_premium | policy_version | event_id | event_time |
|---|---|---|---|---|---|---|
| POL-101 | AUTO_FULL | CANCELLED | 1350.00 | 3 | E101-C | 2026-11-20 11:00:00 |
| POL-202 | AUTO_BASIC | ACTIVE | 950.00 | 3 | E202-C | 2026-11-20 12:30:00 |

### 6.3 Evidencias

| Paso | Envio | Resultados | Grafo del update |
|---|---|---|---|
| 1 | `docs/tanda1.png` | `docs/resultado1.png` | `docs/pipeline_envio1.png` |
| 2 | `docs/tanda2.png` | `docs/resultado2.png` | `docs/pipeline_envio2.png` |
| 3 | `docs/tandareinicio.png` | `docs/resultado3.png` | `docs/pipeline_envio3.png` (0 registros) |
| 4 | `docs/tandareenvio.png` | `docs/resultado4.png` | `docs/pipeline_envio4.png` |

| Paso | Envio | Resultados | Grafo del update |
|---|---|---|---|
| 1 |  [`docs/tanda1.png`](docs/tanda1.png) | [`docs/resultado1.png`](docs/resultado1.png) |  [`docs/pipeline_envio1.png`](docs/pipeline_envio1.png) |
| 2 |  [`docs/tanda2.png`](docs/tanda2.png) | [`docs/resultado2.png`](docs/resultado2.png) |  [`docs/pipeline_envio2.png`](docs/pipeline_envio2.png) |
| 3 |  [`docs/tandareinicio.png`](docs/tandareinicio.png) | [`docs/resultado3.png`](docs/resultado3.png) |  [`docs/pipeline_envio3.png`](docs/pipeline_envio3.png) (0 registros) |
| 4 |  [`docs/tandareenvio.png`](docs/tandareenvio.png) | [`docs/resultado3.png`](docs/resultado3.png) |  [`docs/pipeline_envio4.png`](docs/pipeline_envio4.png) |


---

## 7. Consultas de comprobación

Están en [`scripts/queries.sql`](scripts/queries.sql). Se ejecutan después de cada paso.
