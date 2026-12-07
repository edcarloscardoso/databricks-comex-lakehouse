# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Ingestão Incremental de Dimensões na Bronze com `COPY INTO`
# MAGIC
# MAGIC Este notebook ingere as **5 tabelas auxiliares (domínios)** do MDIC usando **`COPY INTO`**:
# MAGIC - `NCM.csv` → `bronze_dim_ncm`
# MAGIC - `PAIS.csv` → `bronze_dim_pais`
# MAGIC - `VIA.csv` → `bronze_dim_via`
# MAGIC - `URF.csv` → `bronze_dim_urf`
# MAGIC - `UF.csv` → `bronze_dim_uf`
# MAGIC
# MAGIC **Por que `COPY INTO` nas Dimensões (vs Auto Loader nas Fatos)?**
# MAGIC - SQL declarativo, **100% idempotente** (o Delta rastreia internamente os arquivos já carregados — reexecutar não duplica linhas).
# MAGIC - Não exige gerenciar `checkpointLocation` nem `schemaLocation` para poucos arquivos pequenos.
# MAGIC - Suporta subconsulta `FROM (SELECT *, _metadata.file_path ...)` para manter o mesmo padrão de auditoria da camada Bronze.

# COMMAND ----------

import re

IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")

# Allow-list fechada de todas as 18 dimensões auxiliares únicas do MDIC (tabela destino -> arquivo CSV)
DIMENSIONS_ALLOWLIST = (
    ("bronze_dim_isic_cuci", "ISIC_CUCI.csv"),
    ("bronze_dim_nbm", "NBM.csv"),
    ("bronze_dim_nbm_ncm", "NBM_NCM.csv"),
    ("bronze_dim_ncm", "NCM.csv"),
    ("bronze_dim_ncm_cgce", "NCM_CGCE.csv"),
    ("bronze_dim_ncm_cuci", "NCM_CUCI.csv"),
    ("bronze_dim_ncm_fat_agreg", "NCM_FAT_AGREG.csv"),
    ("bronze_dim_ncm_isic", "NCM_ISIC.csv"),
    ("bronze_dim_ncm_ppe", "NCM_PPE.csv"),
    ("bronze_dim_ncm_ppi", "NCM_PPI.csv"),
    ("bronze_dim_ncm_sh", "NCM_SH.csv"),
    ("bronze_dim_ncm_unidade", "NCM_UNIDADE.csv"),
    ("bronze_dim_pais", "PAIS.csv"),
    ("bronze_dim_pais_bloco", "PAIS_BLOCO.csv"),
    ("bronze_dim_uf", "UF.csv"),
    ("bronze_dim_uf_mun", "UF_MUN.csv"),
    ("bronze_dim_urf", "URF.csv"),
    ("bronze_dim_via", "VIA.csv"),
)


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
DIM_VOLUME_DIR = f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{VOLUME_NAME}/dimensoes"

print(f"Origem Dimensões : {DIM_VOLUME_DIR}")
print(f"Destino Bronze   : {CATALOG_NAME}.{BRONZE_SCHEMA}")

# COMMAND ----------

results = []

for table_short_name, csv_filename in DIMENSIONS_ALLOWLIST:
    safe_table_name = validate_identifier(table_short_name, "table_short_name")
    target_table = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{safe_table_name}"

    # 1. Garante existência da tabela Delta vazia (requisito para COPY INTO com mergeSchema)
    spark.sql(
        "CREATE TABLE IF NOT EXISTS IDENTIFIER(:target_table)",
        args={"target_table": target_table},
    )

    # 2. Executa COPY INTO idempotente com auditoria via _metadata
    # Nota: tabela alvo usa IDENTIFIER(:target_table); caminho do Volume e PATTERN
    # são montados apenas a partir de identificadores validados e allow-list fixa.
    copy_sql = f"""
        COPY INTO IDENTIFIER(:target_table)
        FROM (
            SELECT
                *,
                _metadata.file_path AS _source_file,
                _metadata.file_name AS _source_file_name,
                _metadata.file_modification_time AS _source_file_modified_at,
                current_timestamp() AS _ingestion_timestamp
            FROM '{DIM_VOLUME_DIR}'
        )
        FILEFORMAT = CSV
        PATTERN = '{csv_filename}'
        FORMAT_OPTIONS (
            'header' = 'true',
            'delimiter' = ';',
            'quote' = '"',
            'encoding' = 'ISO-8859-1',
            'inferSchema' = 'false',
            'mergeSchema' = 'true'
        )
        COPY_OPTIONS (
            'mergeSchema' = 'true'
        )
    """
    copy_result = spark.sql(copy_sql, args={"target_table": target_table}).collect()[0]

    total_rows = spark.sql(
        "SELECT COUNT(*) AS cnt FROM IDENTIFIER(:target_table)",
        args={"target_table": target_table},
    ).collect()[0]["cnt"]

    print(
        f"[OK] {target_table} ({csv_filename}): "
        f"novas_linhas={copy_result['num_inserted_rows']} | total_tabela={total_rows:,}"
    )

    results.append(
        {
            "table": target_table,
            "source_file": csv_filename,
            "ingestion_method": "COPY INTO (SQL)",
            "num_inserted_rows_this_run": int(copy_result["num_inserted_rows"]),
            "total_rows": int(total_rows),
        }
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação das Dimensões na Camada Bronze

# COMMAND ----------

display(spark.createDataFrame(results))

# COMMAND ----------

# Verifica acentuação correta (encoding ISO-8859-1) na dimensão de Países
display(
    spark.sql(
        """
        SELECT CO_PAIS, NO_PAIS, NO_PAIS_ING, _source_file_name, _ingestion_timestamp
        FROM IDENTIFIER(:target_table)
        LIMIT 10
        """,
        args={"target_table": f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_dim_pais"},
    )
)
