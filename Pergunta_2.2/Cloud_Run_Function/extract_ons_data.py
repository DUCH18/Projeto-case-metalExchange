import functions_framework
import requests  
import logging
import pandas as pd
from google.cloud import storage
from datetime import datetime, date
import os
import io

logger = logging.getLogger(__name__)  

SCHEMA = {
    "carga_energia": ["id_subsistema", "nom_subsistema", "din_instante", "val_cargaenergiamwmed"],
    "geracao_usina": ["din_instante", "id_subsistema", "nom_subsistema", "nom_tipousina", "nom_usina", "val_geracao"],
}

BUCKET_NAME = os.environ.get("GCS_BUCKET", "case-dlake-commodities-bucket")
RAW_PREFIX = "raw/ons"
SILVER_PREFIX = "silver/ons"


def validate_schema(df:pd.DataFrame, dataset:str):
    missing_col = [col for col in SCHEMA[dataset] if col not in df.columns]
    if missing_col:
        raise ValueError(f"Schema inválido para '{dataset}' — colunas faltando: {missing_col}")
    logger.info(f"Schema OK para '{dataset}'")

def fetch_ons_data(dataset: str, year: int) -> pd.DataFrame:
    curr_month = f"{datetime.utcnow().month:02d}"
    urls = {
        "carga_energia": f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/carga_energia_di/CARGA_ENERGIA_{year}.csv",
        "geracao_usina": f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/GERACAO_USINA-2_{year}_{curr_month}.csv",
    }

    url = urls.get(dataset)
    if not url:
        raise ValueError(f"Dataset {dataset} não mapeado.")

    logger.info(f"Downloading {url}")
    df = pd.read_csv(url, sep=";", encoding="utf-8")
    logger.info(f"Rows received: {len(df)}")
    return df

def upload_to_gcs(df:pd.DataFrame, dataset:str, execution_date:date, layer_flag:str) -> str:

    y, m, d = execution_date.year, f"{execution_date.month:02d}", f"{execution_date.day:02d}"

    buffer = io.BytesIO() # buffer para os dados em bytes

    if layer_flag == 'raw':
        blob_path = f"{RAW_PREFIX}/{dataset}/year={y}/month={m}/day={d}/data.csv"
        buffer = io.BytesIO()
        df.to_csv(buffer, index=False)
    
    else :
        blob_path = f"{SILVER_PREFIX}/{dataset}/year={y}/month={m}/day={d}/data.parquet"
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False, engine="pyarrow")
 
    
    buffer.seek(0) # volta para o inicio dos dados
 
    client = storage.Client()
    bucket = client.bucket(BUCKET_NAME)
    blob = bucket.blob(blob_path)
    blob.upload_from_file(buffer, content_type="application/octet-stream")
 
    gcs_uri = f"gs://{BUCKET_NAME}/{blob_path}"
    logger.info(f"Uploaded -> {gcs_uri}")
    return gcs_uri


def to_silver(df:pd.DataFrame, dataset:str) -> pd.DataFrame:
    
    if dataset == "carga_energia":
        df['din_instante'] = pd.to_datetime(df['din_instante'])
        df['id_subsistema'] = df['id_subsistema'].astype(str)
        df['val_cargaenergiamwmed'] = pd.to_numeric(df['val_cargaenergiamwmed'])
        df["nom_subsistema"]  = df["nom_subsistema"].str.strip().str.upper()

        df = df.drop_duplicates()
        df = df.dropna(subset=["din_instante", "val_cargaenergiamwmed"])
 
    elif dataset == "geracao_usina":
        df["din_instante"] = pd.to_datetime(df["din_instante"])
        df["val_geracao"] = round(pd.to_numeric(df["val_geracao"], errors="coerce"), 3)
        df["nom_usina"] = df["nom_usina"].str.strip().str.upper()
        df["nom_tipousina"] = df["nom_tipousina"].str.strip().str.upper()

        df = df.drop_duplicates()
        df = df.dropna(subset=["din_instante", "nom_usina"])


    df["_ingested_at"] = pd.Timestamp.utcnow()
    df["_source"] = "ons"
 
    logger.info(f"Transform OK para '{dataset}' — {len(df)} rows")

    return df

@functions_framework.http
def cloud_function_handler(request):
    request_json = request.get_json(silent=True) or {}

    dataset = request_json.get("dataset")
    year = int(request_json.get("year"))
    
    try:
        df = fetch_ons_data(dataset, year)
        uri_raw = upload_to_gcs(df, dataset, datetime.now(), 'raw')

        validate_schema(df, dataset)

        df = to_silver(df, dataset)
        uri_silver = upload_to_gcs(df, dataset, datetime.now(), 'silver')

        return {"status": "ok", "rows": len(df), 'uri_raw': uri_raw, 'uri_silver': uri_silver}, 200 

    except Exception as e:
        logger.error(f"FALHA [{dataset}/{year}]: {e}")
        return {"status": "error", "message": str(e)}, 500

    