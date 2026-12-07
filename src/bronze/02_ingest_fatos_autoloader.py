# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Ingestão Incremental de Fatos na Bronze com Auto Loader (`cloudFiles`)
# MAGIC
# MAGIC Este notebook ingere de forma **incremental** os arquivos volumosos de
# MAGIC **Exportações (`EXP_*.csv`)** e **Importações (`IMP_*.csv`)** do MDIC usando
# MAGIC **Databricks Auto Loader (`cloudFiles`)** + `trigger(availableNow=True)`:
# MAGIC
# MAGIC - **Por que Auto Loader nas Fatos?**
# MAGIC   - Escala para milhões de linhas e novos arquivos anuais/mensais sem reprocessar histórico.
# MAGIC   - Suporta **Schema Evolution** (`addNewColumns`) e coluna **`_rescued_data`** (nenhum dado malformado quebra a ingestão).
# MAGIC   - Mantém checkpoint e schema inferido dentro do próprio **Unity Catalog Volume** (`_checkpoints/`).
# MAGIC   - Mantém `cloudFiles.inferColumnTypes = false` na Bronze para preservar **zeros à esquerda** de códigos oficiais como `CO_NCM` (8 dígitos) e `CO_URF` — a tipagem ocorre na camada Silver.
# MAGIC   - Registra auditoria completa via **`_metadata`** (`file_path`, `file_name`, `file_modification_time`) + `_ingestion_timestamp`.

# COMMAND ----------

import re

from pyspark.sql import functions as F

IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")


def validate_identifier(value: str, field_name: str) -> str:
    """Valida identificadores do Unity Catalog contra allow-list estrita."""
    cleaned = value.strip()
    if not IDENTIFIER_PATTERN.match(cleaned):
        raise ValueError(
            f"Parâmetro inválido para '{field_name}': use apenas letras, números e '_'."
        )
    return cleaned


dbutils.widgets.text("catalog_name", "workspace", "Catálogo (Unity Catalog)")
dbutils.widgets.text("schema_prefix", "comex_dev", "Prefixo dos Schemas")
dbutils.widgets.text("volume_name", "mdic_landing", "Nome do Volume Raw")

CATALOG_NAME = validate_identifier(dbutils.widgets.get("catalog_name"), "catalog_name")
SCHEMA_PREFIX = validate_identifier(dbutils.widgets.get("schema_prefix"), "schema_prefix")
VOLUME_NAME = validate_identifier(dbutils.widgets.get("volume_name"), "volume_name")

RAW_SCHEMA = f"{SCHEMA_PREFIX}_raw"
BRONZE_SCHEMA = f"{SCHEMA_PREFIX}_bronze"
BASE_VOLUME_PATH = f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{VOLUME_NAME}"

print(f"Origem Volume  : {BASE_VOLUME_PATH}")
print(f"Destino Bronze : {CATALOG_NAME}.{BRONZE_SCHEMA}")

# COMMAND ----------

def ingest_fact_with_autoloader(
    entity_name: str,
    landing_subfolder: str,
    file_glob_filter: str,
) -> dict:
    """Executa ingestão incremental em micro-batch (availableNow=True) via Auto Loader."""
    safe_entity = validate_identifier(entity_name, "entity_name")
    source_path = f"{BASE_VOLUME_PATH}/{landing_subfolder}"
    checkpoint_base = f"{BASE_VOLUME_PATH}/_checkpoints/autoloader_{safe_entity}"
    schema_location = f"{checkpoint_base}/schema"
    checkpoint_location = f"{checkpoint_base}/checkpoint"
    target_table = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_{safe_entity}"

    print(f"[AUTO LOADER] {source_path} ({file_glob_filter}) -> {target_table}")

    df_stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_location)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", file_glob_filter)
        .option("header", "true")
        .option("delimiter", ";")
        .option("quote", '"')
        .option("encoding", "ISO-8859-1")
        .load(source_path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_file_name", F.col("_metadata.file_name"))
        .withColumn("_source_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )

    query = (
        df_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_location)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()

    # Coleta métricas de auditoria pós-ingestão (query parametrizada com IDENTIFIER)
    stats = spark.sql(
        """
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT _source_file_name) AS distinct_files,
            SUM(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows
        FROM IDENTIFIER(:target_table)
        """,
        args={"target_table": target_table},
    ).collect()[0]

    print(
        f"[OK] {target_table}: {stats['total_rows']:,} linhas | "
        f"{stats['distinct_files']} arquivo(s) | {stats['rescued_rows']} rescued"
    )
    return {
        "table": target_table,
        "ingestion_method": "Auto Loader (cloudFiles)",
        "total_rows": int(stats["total_rows"]),
        "distinct_files": int(stats["distinct_files"]),
        "rescued_rows": int(stats["rescued_rows"]),
    }


FACT_INGESTION_CONFIG = (
    ("exportacoes", "exportacoes", "EXP_*.csv"),
    ("importacoes", "importacoes", "IMP_*.csv"),
)

metrics = [
    ingest_fact_with_autoloader(entity, folder, pattern)
    for entity, folder, pattern in FACT_INGESTION_CONFIG
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação das Tabelas Fato na Camada Bronze

# COMMAND ----------

display(spark.createDataFrame(metrics))

# COMMAND ----------

# Amostra rápida com as colunas de auditoria (_metadata + _rescued_data)
display(
    spark.sql(
        """
        SELECT CO_ANO, CO_MES, CO_NCM, CO_PAIS, SG_UF_NCM, VL_FOB,
               _source_file_name, _ingestion_timestamp, _rescued_data
        FROM IDENTIFIER(:target_table)
        LIMIT 10
        """,
        args={"target_table": f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_exportacoes"},
    )
)
