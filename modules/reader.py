import os
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

def read_query_from_file(file_path: str) -> str:
    """
    Lee el contenido de un archivo SQL.
    """
    with open(file_path, "r", encoding="utf-8") as f:
        return f.read()

def read_top100_from_bq(query_file: str):
    """
    Ejecuta el query en BigQuery y devuelve los resultados como lista de dicts.
    """
    bq_hook = BigQueryHook(
        gcp_conn_id="google_cloud_default",  # Ajusta si usas otro conn_id
        use_legacy_sql=False
    )
    
    sql = read_query_from_file(query_file)
    df = bq_hook.get_pandas_df(sql)
    return df.to_dict(orient="records")
