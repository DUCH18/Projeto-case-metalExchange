# 📊 Data Engineering — Case Challenge | dr.consulta

Repositório com as soluções para o case técnico de Data Engineering da dr.consulta, cobrindo análise de commodities da LME, arquitetura de pipeline cloud e implementação de ingestão de dados do setor elétrico brasileiro.

---

## 📁 Estrutura do Repositório

```
├── Pergunta_1/
│   └── notebook_databricks        # Relatório analítico — LME Commodities
│
├── Pergunta_2.1/
│   └── Diagrama de arquitetura cloud excalidraw
│
├── Pergunta_2.2/
│   ├── 
│   │   ├── dag_ons_data_ingestion.py   # DAG de orquestração
│   │   └── SQL_jobs/
│   │       ├── create_tables.sql       # Criação das tabelas Gold no BigQuery
│   │       ├── populate_dims.sql       # MERGE nas dimensões
│   │       └── populate_facts.sql      # MERGE nas facts
│   └── cloud_run_functions/
│       ├── extract_ons_data.py                     # Cloud Function — extração ONS
│       └── requirements.txt
│
└── README.md
```

---

## 🔷 Pergunta 1 — Relatório de Commodities (LME)

### Objetivo
Análise dos preços históricos de commodities negociadas na London Metal Exchange (LME), com métricas, indicadores e recomendações para stakeholders.

### Fonte de Dados
[Westmetall](https://www.westmetall.com/en/markdaten.php) — preços históricos diários desde 2008.

### Commodities Analisadas
| Commodity | Field LME |
|---|---|
| Copper | LME_Cu_cash |
| Tin | LME_Sn_cash |
| Lead | LME_Pb_cash |
| Zinc | LME_Zn_cash |
| Aluminium | LME_Al_cash |
| Nickel | LME_Ni_cash |

### Métricas do Relatório
- Preços Cash Settlement e 3 meses (USD/ton)
- Estoques LME por commodity
- Variação diária (%)
- Médias móveis 30d e 90d
- Volatilidade histórica
- Correlação entre commodities
- Contango / Backwardation
- Performance anual por commodity

### Como Executar
1. Importe o arquivo `Pergunta_1/lme_relatorio_analitico (1).py` no Databricks
2. Na primeira célula, instale as dependências:
```python
%pip install lxml nbformat>=4.2.0
```
3. Execute todas as células em sequência

### Principais Achados (2024–2026)
| Indicador | Observação |
|---|---|
| **Commodity mais volátil** | Tin — 2.22% desvio padrão diário |
| **Commodity mais estável** | Lead — 1.13% |
| **Maior correlação** | Copper × Tin (0.97) |
| **Correlação negativa** | Lead × Aluminium (-0.41) |
| **Backwardation** | Aluminium — sinal de oferta apertada |
| **Maior contango** | Tin (+325 USD/t) e Nickel (+180 USD/t) |

---

## 🔷 Pergunta 2.1 — Arquitetura de Pipeline (End-to-End)

### Diagrama
O arquivo `Pergunta_2.1/case-gcp-diagrm.excalidraw` pode ser aberto em [excalidraw.io]

### Stack GCP

| Camada | Serviço | Responsabilidade |
|---|---|---|
| Ingestão | Cloud Functions (Python) | Extração das APIs públicas |
| Orquestração | Cloud Composer (Airflow) | Agendamento, retry e backfill |
| Storage | Cloud Storage (GCS) | Data Lake — raw / silver / gold |
| Transformação | BigQuery | Modelo dimensional — dims e facts |
| Visualização | Looker Studio | Dashboards analíticos |
| Observabilidade | Cloud Monitoring + Slack | Alertas de falha e dado zerado |

### Modelo Medallion (Data Lake)

```
GCS
├── raw/ons/{dataset}/year={y}/month={m}/day={d}/data.csv       ← dado bruto
└── silver/ons/{dataset}/year={y}/month={m}/day={d}/data.parquet ← dado limpo e tipado
```

### Backfill
O particionamento por `year/month/day` no GCS permite reprocessar qualquer partição isoladamente. No Airflow, basta setar `catchup=True` e definir o intervalo de datas desejado.

### Observabilidade
- `on_failure_callback` em todas as tasks → envia alerta no Slack com DAG, task, data e link para logs
- Cloud Function retorna `500` em caso de erro → Airflow marca task como falha e aciona retry
- Validação de dados zerados no Python antes de salvar no Silver — falha explícita se detectado

---

## 🔷 Pergunta 2.2 — Pipeline de Ingestão

### Fontes de Dados
| Fonte | Formato | Dados |
|---|---|---|
| [ONS](https://dados.ons.org.br/) | CSV | Geração por usina e carga de energia |


### Fluxo da Pipeline

```
API / S3 Público (ONS)
        ↓
Cloud Function (Python)
  ├── fetch_ons_data()        → baixa CSV da fonte
  ├── upload_to_gcs(raw)      → salva CSV bruto no Bronze
  ├── validate_schema()       → valida colunas obrigatórias
  ├── to_silver()             → tipifica, limpa, remove duplicatas
  └── upload_to_gcs(silver)   → salva Parquet no Silver
        ↓
Cloud Composer (Airflow DAG)
  ├── extract_carga_energia   → HttpOperator → Cloud Function
  ├── extract_geracao_usina   → HttpOperator → Cloud Function
  ├── create_tables_bq        → BigQueryInsertJobOperator
  ├── populate_dims_bq        → BigQueryInsertJobOperator
  └── populate_facts_bq       → BigQueryInsertJobOperator
        ↓
BigQuery Gold
  ├── dim_subsistema
  ├── dim_estado
  ├── dim_usina
  ├── usina_fact
  └── carga_fact
```

### Modelo Dimensional

```
dim_subsistema ──┐
dim_estado     ──┼──► usina_fact
dim_usina      ──┘

dim_subsistema ──► carga_fact
```

### Deploy da Cloud Function

```bash
gcloud functions deploy extract-ons-data \
  --gen2 \
  --runtime=python311 \
  --trigger-http \
  --entry-point=cloud_function_handler \
  --region=us-central1 \
  --set-env-vars GCS_BUCKET=seu-bucket
```

### Deploy da DAG no Composer

```bash
# DAG
gcloud storage cp airflow/dag_ons_data_ingestion.py \
  gs://seu-composer-bucket/dags/

# SQL files
gcloud storage cp -r airflow/SQL_jobs/ \
  gs://seu-composer-bucket/dags/SQL_jobs/
```

### Configurar Connection no Airflow
```
Admin → Connections → Add

Conn Id:    cloud_function_handler
Conn Type:  HTTP
Host:       https://SUA-CLOUD-FUNCTION-URL.run.app
```

### Dependências

```
# requirements.txt
functions-framework==3.*
pandas
requests
google-cloud-storage
pyarrow
```

---

## 🛠️ Tecnologias Utilizadas

| Tecnologia | Uso |
|---|---|
| Python 3.11 | Extração, validação e transformação |
| Apache Airflow | Orquestração da pipeline |
| Google Cloud Functions | Workers de extração (serverless) |
| Google Cloud Storage | Data Lake (raw / silver) |
| BigQuery | Data Warehouse (gold) |
| Cloud Composer | Airflow gerenciado no GCP |
| Looker Studio | Visualização e dashboards |
| Databricks | Análise exploratória e relatório |
| Plotly | Visualizações interativas |
| dbt (futuro) | Evolução para transformações versionadas |

---

## 👤 Autor
**Felipe DUchen**
Case técnico — Data Engineering | dr.consulta