# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Validação Automatizada (Smoke Test) da Camada Bronze + Query Analysis
# MAGIC
# MAGIC Esta task final (fan-in do DAG) valida automaticamente se **todas as 7 tabelas Bronze**
# MAGIC foram carregadas corretamente após o Auto Loader e o `COPY INTO`:
# MAGIC
# MAGIC 1. Existência e volumetria (`COUNT(*) > 0`) das 2 fatos + 5 dimensões.
# MAGIC 2. Contagem por `CO_ANO` e `_source_file_name` (comprova carga incremental sem duplicidade).
# MAGIC 3. Auditoria de `_rescued_data` nas tabelas fato.
# MAGIC 4. Verificação prática de **Query Analysis (`EXPLAIN FORMATTED`)**: Narrow vs Wide.

# COMMAND ----------

import re

IDENTIFIER_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")

EXPECTED_TABLES = (
    ("bronze_exportacoes", "fact", "Auto Loader (cloudFiles)"),
    ("bronze_importacoes", "fact", "Auto Loader (cloudFiles)"),
    ("bronze_dim_isic_cuci", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_nbm", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_nbm_ncm", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_cgce", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_cuci", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_fat_agreg", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_isic", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_ppe", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_ppi", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_sh", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_ncm_unidade", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_pais", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_pais_bloco", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_uf", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_uf_mun", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_urf", "dim", "COPY INTO (SQL)"),
    ("bronze_dim_via", "dim", "COPY INTO (SQL)"),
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

CATALOG_NAME = validate_identifier(dbutils.widgets.get("catalog_name"), "catalog_name")
SCHEMA_PREFIX = validate_identifier(dbutils.widgets.get("schema_prefix"), "schema_prefix")
BRONZE_SCHEMA = f"{SCHEMA_PREFIX}_bronze"

print(f"Validando schema Bronze: {CATALOG_NAME}.{BRONZE_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Smoke Test: Existência, Volumetria e Integridade das 7 Tabelas

# COMMAND ----------

audit_rows = []
failures = []

for table_name, table_kind, method in EXPECTED_TABLES:
    full_name = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
    if not spark.catalog.tableExists(full_name):
        failures.append(f"Tabela ausente: {full_name}")
        continue

    if table_kind == "fact":
        row = spark.sql(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT _source_file_name) AS distinct_files,
                SUM(CASE WHEN _rescued_data IS NOT NULL THEN 1 ELSE 0 END) AS rescued_rows
            FROM IDENTIFIER(:full_name)
            """,
            args={"full_name": full_name},
        ).collect()[0]
        total_rows = int(row["total_rows"])
        distinct_files = int(row["distinct_files"])
        rescued_rows = int(row["rescued_rows"])
    else:
        row = spark.sql(
            """
            SELECT
                COUNT(*) AS total_rows,
                COUNT(DISTINCT _source_file_name) AS distinct_files
            FROM IDENTIFIER(:full_name)
            """,
            args={"full_name": full_name},
        ).collect()[0]
        total_rows = int(row["total_rows"])
        distinct_files = int(row["distinct_files"])
        rescued_rows = 0

    if total_rows == 0:
        failures.append(f"Tabela vazia (0 linhas): {full_name}")

    audit_rows.append(
        {
            "table": full_name,
            "type": table_kind,
            "method": method,
            "total_rows": total_rows,
            "distinct_files": distinct_files,
            "rescued_rows": rescued_rows,
            "status": "PASS" if total_rows > 0 else "FAIL",
        }
    )

display(spark.createDataFrame(audit_rows))

if failures:
    raise AssertionError("Falha na validação da Camada Bronze:\n- " + "\n- ".join(failures))

print(f"[PASS] Todas as {len(EXPECTED_TABLES)} tabelas Bronze validadas com sucesso!")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Auditoria por Ano e Arquivo Fonte (Prova de Ingestão Incremental)

# COMMAND ----------

display(
    spark.sql(
        """
        SELECT 'exportacoes' AS fluxo, CO_ANO, _source_file_name, COUNT(*) AS qtd_registros
        FROM IDENTIFIER(:exp_table)
        GROUP BY CO_ANO, _source_file_name
        UNION ALL
        SELECT 'importacoes' AS fluxo, CO_ANO, _source_file_name, COUNT(*) AS qtd_registros
        FROM IDENTIFIER(:imp_table)
        GROUP BY CO_ANO, _source_file_name
        ORDER BY fluxo, CO_ANO, _source_file_name
        """,
        args={
            "exp_table": f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_exportacoes",
            "imp_table": f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_importacoes",
        },
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Query Analysis (`EXPLAIN FORMATTED`): Narrow vs Wide na Prática

# COMMAND ----------

exp_table = f"{CATALOG_NAME}.{BRONZE_SCHEMA}.bronze_exportacoes"

print("=" * 80)
print("PLANO FÍSICO 1 — TRANSFORMAÇÃO NARROW (Filter + Select: SEM Shuffle/Exchange)")
print("=" * 80)
df_narrow = spark.sql(
    """
    SELECT CO_ANO, CO_MES, CO_NCM, SG_UF_NCM, VL_FOB
    FROM IDENTIFIER(:exp_table)
    WHERE SG_UF_NCM = 'SP'
    """,
    args={"exp_table": exp_table},
)
df_narrow.explain("formatted")

print("\n" + "=" * 80)
print("PLANO FÍSICO 2 — TRANSFORMAÇÃO WIDE (GroupBy + Agg: COM Shuffle/Exchange)")
print("=" * 80)
df_wide = spark.sql(
    """
    SELECT SG_UF_NCM, COUNT(*) AS total_operacoes
    FROM IDENTIFIER(:exp_table)
    GROUP BY SG_UF_NCM
    ORDER BY total_operacoes DESC
    """,
    args={"exp_table": exp_table},
)
df_wide.explain("formatted")
