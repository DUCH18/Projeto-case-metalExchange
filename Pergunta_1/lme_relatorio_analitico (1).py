# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC **Objetivo:** Análise dos preços históricos de commodities negociadas na LME, com métricas, indicadores e recomendações para stakeholders.
# MAGIC
# MAGIC **Fonte:** [Westmetall](https://www.westmetall.com/en/markdaten.php)
# MAGIC
# MAGIC **Commodities:** Copper, Tin, Lead, Zinc, Aluminium, Nickel

# COMMAND ----------

# MAGIC %md
# MAGIC Extração

# COMMAND ----------

# MAGIC %pip install nbformat>=4.2.0

# COMMAND ----------

# MAGIC %pip install lxml

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
from datetime import datetime
import plotly.io as pio
pio.renderers.default = "databricks"
# Paleta de cores por commodity
COLORS = {
    "Copper":    "#b87333",
    "Tin":       "#72838a",
    "Lead":      "#6e6e6e",
    "Zinc":      "#4f7f8b",
    "Aluminium": "#848789",
    "Nickel":    "#2e8b57",
}

BASE_URL   = "https://www.westmetall.com/en/markdaten.php?action=table&field={field}"


COMMODITIES = {
    "Copper":    "LME_Cu_cash",
    "Tin":       "LME_Sn_cash",
    "Lead":      "LME_Pb_cash",
    "Zinc":      "LME_Zn_cash",
    "Aluminium": "LME_Al_cash",
    "Nickel":    "LME_Ni_cash",
}

# COMMAND ----------

MONTH_MAP = {
    "January": "01", "February": "02", "March": "03",    "April": "04",
    "May": "05",     "June": "06",     "July": "07",      "August": "08",
    "September": "09","October": "10", "November": "11",  "December": "12"
}

def parse_date(date_str):
    try:
        parts = str(date_str).strip().split(" ")
        # "17. April 2026" → ["17.", "April", "2026"]
        day   = parts[0].replace(".", "").zfill(2)
        month = MONTH_MAP.get(parts[1], "01")
        year  = parts[2]
        return pd.Timestamp(f"{year}-{month}-{day}")
    except:
        return pd.NaT


# COMMAND ----------

# DBTITLE 1,Cell 8
def fetch_commodity(commodity: str, field: str) -> pd.DataFrame:
    url = BASE_URL.format(field=field)
    tables = pd.read_html(url, thousands=",")
    
 
    frames = []
    for table in tables:
        if len(table) > 5: 
            df_temp = table.copy()
            
            if len(df_temp.columns) == 4:
                df_temp.columns = ["date", "cash_usd_t", "three_month_usd_t", "stock_tons"]
                
                df_temp = df_temp[df_temp["date"] != "date"]
                frames.append(df_temp)
    
    df = pd.concat(frames, ignore_index=True)
    df["commodity"] = commodity
    return df

def fetch_all() -> pd.DataFrame:
    frames = []
    for commodity, field in COMMODITIES.items():
        try:
            frames.append(fetch_commodity(commodity, field))
            print(f"{commodity} fetched")
        except Exception as e:
            print(f"XX{commodity}: {e}")
    return pd.concat(frames, ignore_index=True)

def clean(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["date"] = df["date"].apply(parse_date)
    df = df.dropna(subset=["date"])
    for col in ["cash_usd_t", "three_month_usd_t"]:
        df[col] = pd.to_numeric(
            df[col].astype(str).str.replace(",", "", regex=False), errors="coerce"
        ).round(2)
    df["stock_tons"] = pd.to_numeric(
        df["stock_tons"].astype(str).str.replace(",", "", regex=False), errors="coerce"
    )
    df = df.drop_duplicates(subset=["date", "commodity"])
    df = df.sort_values(["commodity", "date"]).reset_index(drop=True)

    # Métricas deriadas
    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    df["year_month"] = df["date"].dt.to_period("M").astype(str)
    df["daily_chg_pct"] = (
        df.groupby("commodity")["cash_usd_t"]
        .pct_change().mul(100).round(2)
    )
    df["ma_30d"] = (
        df.groupby("commodity")["cash_usd_t"]
        .transform(lambda x: x.rolling(30, min_periods=1).mean()).round(2)
    )
    df["ma_90d"] = (
        df.groupby("commodity")["cash_usd_t"]
        .transform(lambda x: x.rolling(90, min_periods=1).mean()).round(2)
    )
    df["contango"] = (df["three_month_usd_t"] - df["cash_usd_t"]).round(2)
    df["volatility_30d"] = (
        df.groupby("commodity")["daily_chg_pct"]
        .transform(lambda x: x.rolling(30, min_periods=1).std()).round(2)
    )
    return df

print("Extraindo dados...")
df_raw = fetch_all()
df = clean(df_raw)
df_2024  = df[df["year"] >= 2024]   # foco nos últimos 2 anos para análises

print(f"\nTotal: {len(df):,} registros | {df['commodity'].nunique()} commodities")
print(f"Período: {df['date'].min().date()} → {df['date'].max().date()}")

# COMMAND ----------

# MAGIC %md
# MAGIC Preços Atuais

# COMMAND ----------

latest = (
    df.sort_values("date")
    .groupby("commodity")
    .last()
    .reset_index()
    [["commodity", "date", "cash_usd_t", "three_month_usd_t", "stock_tons", "daily_chg_pct", "contango"]]
)
latest.columns = ["Commodity", "Date", "Cash (USD/t)", "3M (USD/t)", "Stock (t)", "Chg% Day", "Contango"]
display(latest)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Evolução Histórica de Preços

# COMMAND ----------

# DBTITLE 1,Cell 13
fig = px.line(
    df_2024,
    x="date", y="cash_usd_t", color="commodity",
    color_discrete_map=COLORS,
    title="Preços LME - Cash Settlement (USD/toneladass) / 2024 a 2026",
    labels={"cash_usd_t": "USD/ton", "date": "", "commodity": "Commodity"},
)
fig.update_layout(hovermode="x unified", template="plotly_white", height=500)
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC Volatilidade  / Risco por Commodity

# COMMAND ----------

vol = (
    df_2024.groupby("commodity")["daily_chg_pct"]
    .std().round(2).reset_index()
    .rename(columns={"daily_chg_pct": "volatility_pct"})
    .sort_values("volatility_pct", ascending=True)
)

fig = px.bar(
    vol, x="volatility_pct", y="commodity", orientation="h",
    color="commodity", color_discrete_map=COLORS,
    title="Volatilidade Anualizada por Commodity (Desvio Padrão % Diário) / 2024 a 2026",
    labels={"volatility_pct": "Volatilidade (%)", "commodity": ""},
    text="volatility_pct",
)
fig.update_traces(textposition="outside")
fig.update_layout(showlegend=False, template="plotly_white", height=400)
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Correlação entre Commodities

# COMMAND ----------

pivot = df_2024.pivot_table(index="date", columns="commodity", values="cash_usd_t")
corr  = pivot.corr().round(2)

fig = px.imshow(
    corr,
    text_auto=True,
    color_continuous_scale="RdBu_r",
    title="Correlação de Preços entre Commodities / 2024 a 2026",
    zmin=-1, zmax=1,
)
fig.update_layout(template="plotly_white", height=500)
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Estoques LME — Oferta no Mercado

# COMMAND ----------

fig = px.area(
    df_2024,
    x="date", y="stock_tons", color="commodity",
    color_discrete_map=COLORS,
    title="Estoques LME por Commodity (toneladas) | 2024 a 2026",
    labels={"stock_tons": "Toneladas", "date": "", "commodity": "Commodity"},
)
fig.update_layout(hovermode="x unified", template="plotly_white", height=450)
fig.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Performance Anual — Variação % por Ano

# COMMAND ----------

perf = []
for commodity, grp in df.groupby("commodity"):
    for year, ygrp in grp.groupby("year"):
        ygrp = ygrp.sort_values("date")
        if len(ygrp) < 2:
            continue
        chg = ((ygrp["cash_usd_t"].iloc[-1] / ygrp["cash_usd_t"].iloc[0]) - 1) * 100
        perf.append({"commodity": commodity, "year": str(year), "chg_pct": round(chg, 2)})

df_perf = pd.DataFrame(perf)

fig = px.bar(
    df_perf[df_perf["year"].isin(["2022","2023","2024","2025","2026"])],
    x="year", y="chg_pct", color="commodity",
    barmode="group",
    color_discrete_map=COLORS,
    title="Performance Anual por Commodity (%)",
    labels={"chg_pct": "Variação %", "year": "Ano", "commodity": "Commodity"},
    text="chg_pct",
)
fig.add_hline(y=0, line_dash="dash", line_color="black")
fig.update_traces(textposition="outside", texttemplate="%{text:.1f}%")
fig.update_layout(template="plotly_white", height=500)
fig.show()

# COMMAND ----------

# DBTITLE 1,Cell 21
# MAGIC %md
# MAGIC # Conclusões & Recomendações
# MAGIC
# MAGIC ## Principais Achados (2024–2026)
# MAGIC
# MAGIC | Indicador | Observação |
# MAGIC |---|---|
# MAGIC | **Commodity mais volátil** | **Tin** — volatilidade de 2.22% (desvio padrão diário) |
# MAGIC | **Commodity mais estável** | **Lead** — volatilidade de apenas 1.13% |
# MAGIC | **Maior correlação** | **Copper × Tin** (0.97) — movimentos quase idênticos |
# MAGIC | **Correlação negativa** | **Lead × Aluminium** (-0.41) — bom par para diversificação |
# MAGIC | **Backwardation** | **Aluminium** (-28 USD/t) — sinal de oferta apertada |
# MAGIC | **Maior contango** | **Tin** (+325 USD/t) e **Nickel** (+180 USD/t) — excesso de oferta futura |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Recomendações por Stakeholder
# MAGIC
# MAGIC **Gestores de Risco:**
# MAGIC * Priorizar hedge em **Tin** e **Zinc** devido à alta volatilidade (>1.5%)
# MAGIC * **Copper e Tin** são altamente correlacionados (0.97), diversificar entre ambos não reduz risco
# MAGIC * Considerar **Lead** em carteiras para reduzir volatilidade geral do portfólio
# MAGIC
# MAGIC **Compradores Industriais:**
# MAGIC * **Aluminium** em backwardation indica pressão de demanda — considerar compras antecipadas
# MAGIC * **Tin** e **Nickel** em alto contango sugerem que mercado prevê oferta futura abundante
# MAGIC * Monitorar estoques LME: quedas acentuadas historicamente precedem altas de preço
# MAGIC
# MAGIC **Investidores/Traders:**
# MAGIC * Cruzamento de **MA 30d × MA 90d** pode sinalizar pontos de entrada/saída
# MAGIC * Alto contango em **Tin** apesar da volatilidade sugere oportunidades de carry trade
# MAGIC * **Lead** apresenta comportamento descorrelacionado — potencial para estratégias market-neutral