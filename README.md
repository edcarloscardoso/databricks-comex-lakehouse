# Comex Lakehouse — Databricks Data Engineering (MDIC / Comex Stat)

Projeto prático de **Engenharia de Dados ponta a ponta no Databricks**, construído em formato **Build in Public** (7 episódios) sobre a base pública bruta de **Comércio Exterior do Brasil (MDIC — Comex Stat)**, mapeado 100% para o exame **Databricks Certified Data Engineer Associate**.

---

## Arquitetura do Projeto

```mermaid
flowchart LR
    MDIC["MDIC Comex Stat\n(CSVs EXP, IMP, Dimensões)"] --> VOL["Unity Catalog Volume\n/Volumes/workspace/comex_dev_raw/mdic_landing"]
    VOL -->|"Auto Loader / COPY INTO"| BRONZE["Bronze\n(Delta Raw + _metadata)"]
    BRONZE -->|"PySpark / DLT + Expectations"| SILVER["Silver\n(Limpeza, Joins, SCD)"]
    SILVER -->|"Modelagem Dimensional"| GOLD["Gold\n(Balança Comercial & Logística)"]
    GOLD --> BI["Databricks SQL\n(AI/BI Dashboard & Alertas)"]
```

---

## Estrutura do Repositório (Databricks Asset Bundles)

```text
databricks-comex-lakehouse/
├── databricks.yml                          # Definição do Bundle, variáveis e targets (dev/prod)
├── resources/
│   ├── setup_unity_catalog_job.yml         # Lakeflow Job Serverless para provisionar Unity Catalog
│   └── bronze_ingestion_job.yml            # Lakeflow Job Multi-Task: Auto Loader + COPY INTO + Smoke Test
├── scripts/
│   └── load_mdic_to_volume.py              # Extrator externo (MDIC HTTPS -> Unity Catalog Volume via CLI)
└── src/
    ├── setup/
    │   └── 00_setup_unity_catalog.py       # Notebook idempotente: schemas Medallion + Volume
    ├── bronze/                             # Episódio 2: Auto Loader (Fatos) + COPY INTO (18 Dimensões) + Validação
    │   ├── 02_ingest_fatos_autoloader.py
    │   ├── 03_ingest_dimensoes_copy_into.py
    │   └── 04_validate_bronze_layer.py
    ├── silver/                             # Episódios 4 e 5: Transformações + DLT Expectations
    └── gold/                               # Episódio 6: Tabelas Analíticas + Databricks SQL
```

---

## Trilha dos Episódios (Certificação Associate)

| Episódio | Tema | Domínios da Prova | Status |
| :---: | :--- | :--- | :---: |
| **01** | Setup Profissional: Databricks CLI, OAuth, DABs & Unity Catalog | Lakehouse Platform, Production Pipelines, Governance | Concluído |
| **02** | Ingestão Incremental na Bronze (Auto Loader vs `COPY INTO`) | Incremental Data Processing, ELT | Concluído |
| **03** | Deep Dive no Delta Lake (ACID, Time Travel, `MERGE`, Liquid Clustering) | Lakehouse Platform | Planejado |
| **04** | Camada Silver com PySpark & Spark SQL (Joins, Views, UDFs) | ELT with Spark SQL & Python | Planejado |
| **05** | Pipelines Declarativos (DLT) & Data Quality (*Expectations*) | Incremental Data Processing | Planejado |
| **06** | Camada Gold, Databricks SQL, AI/BI Dashboard & Alertas | Governance & Databricks SQL | Planejado |
| **07** | Orquestração Multi-Task, Linhagem no Unity Catalog & CI/CD | Production Pipelines & Governance | Planejado |

---

## Como Executar o Episódio 1 (Setup do Zero)

### Pré-requisitos
- Conta no **Databricks Free Edition** (Serverless + Unity Catalog)
- `git`, `python3 (>=3.11)` e `databricks` CLI (`>= v0.220` / `v1.x`)

### 1. Autenticação OAuth U2M (sem tokens hardcoded)
```bash
databricks auth login \
  --host https://dbc-bc85b8d9-abfd.cloud.databricks.com \
  --profile comex-free
```

Verifique a conexão:
```bash
databricks current-user me --profile comex-free
```

### 2. Validar o Databricks Asset Bundle (DABs)
```bash
databricks bundle validate -t dev
```

### 3. Fazer o Deploy do Bundle para o Workspace
```bash
databricks bundle deploy -t dev
```

### 4. Executar o Job Serverless de Provisionamento do Unity Catalog
```bash
databricks bundle run setup_unity_catalog_job -t dev
```

Após a execução, verifique no **Catalog Explorer** do Databricks os schemas criados em `workspace`:
- `workspace.comex_dev_raw` (com o Managed Volume `mdic_landing`)
- `workspace.comex_dev_bronze`
- `workspace.comex_dev_silver`
- `workspace.comex_dev_gold`

---

## Como Executar o Episódio 2 (Ingestão Incremental na Bronze)

Por segurança, o compute Serverless do **Databricks Free Edition** bloqueia saída (egresso) para domínios públicos arbitrários na internet (ex.: `balanca.mdic.gov.br`), assim como ambientes corporativos com *Serverless Egress Control*. Por isso adotamos uma **arquitetura desacoplada de mercado**:

1. **Extrator externo ([scripts/load_mdic_to_volume.py](scripts/load_mdic_to_volume.py)):** baixa os CSVs oficiais do MDIC (`EXP_<ANO>.csv`, `IMP_<ANO>.csv` e todas as **18 tabelas auxiliares únicas**) com verificação TLS completa (CA intermediária GlobalSign/SERPRO) e envia para o **Unity Catalog Volume** via Databricks Files API (`databricks fs cp`).
2. **Lakeflow Job Serverless (`bronze_ingestion_job`):** lê exclusivamente do Volume em **3 tasks** (fan-out paralelo + fan-in):
   - **`ingest_fatos_autoloader`** *(em paralelo)*: ingere Exportações e Importações em `bronze_exportacoes` e `bronze_importacoes` com **Auto Loader (`cloudFiles`)** + `trigger(availableNow=True)` + `_rescued_data` + `_metadata`.
   - **`ingest_dimensoes_copy_into`** *(em paralelo)*: ingere todas as **18 dimensões auxiliares (`bronze_dim_*`)** com **`COPY INTO`** idempotente em SQL.
   - **`validate_bronze_layer`**: executa smoke test automatizado das **20 tabelas Bronze** + auditoria por ano + `EXPLAIN FORMATTED` (Narrow vs Wide).

```bash
# 1. Baixar ano 2024 + 18 dimensões do MDIC e enviar ao Unity Catalog Volume
python3 scripts/load_mdic_to_volume.py --years 2024

# 2. Deploy e 1ª execução do Job Bronze (2024 + 18 dimensões)
databricks bundle deploy -t dev
databricks bundle run bronze_ingestion_job -t dev

# 3. Teste de carga incremental: envia só 2025 para o Volume e reexecuta (sem duplicar 2024!)
python3 scripts/load_mdic_to_volume.py --years 2024,2025
databricks bundle run bronze_ingestion_job -t dev
```

---

## Fonte dos Dados
- **MDIC — Comex Stat (Base de Dados Bruta):** https://www.gov.br/mdic/pt-br/assuntos/comercio-exterior/estatisticas/base-de-dados-bruta
