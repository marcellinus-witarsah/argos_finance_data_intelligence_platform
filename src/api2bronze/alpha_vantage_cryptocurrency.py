import argparse
import hashlib
from datetime import datetime, timezone

import requests
from databricks.sdk.runtime import dbutils
from pyspark.sql import types as T

from common.api_client_alpha_vantage import APIClientAlphaVantage
from common.logger import logger
from common.spark_session import spark


def main():
    # ============================================================
    # PROCESS COMMAND LINE ARGUMENTS
    # ============================================================
    parser = argparse.ArgumentParser(
        description="Databricks job with catalog and schema parameters",
    )
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--market", required=True)
    args = parser.parse_args()

    # ============================================================
    # PREPARE API PARAMETERS
    # ============================================================
    tbl_nm = "alpha_vantage_cryptocurrency"
    ALPHA_VANTAGE_API_KEY = dbutils.secrets.get(scope="argos_finance", key="ALPHA_VANTAGE_API_KEY")
    url = "https://www.alphavantage.co/query"
    query_params = {
        "function": "DIGITAL_CURRENCY_DAILY",
        "symbol": args.symbol,
        "market": args.market,
        "datatype": "json",
        "apikey": ALPHA_VANTAGE_API_KEY,
    }
    headers = {}

    # ============================================================
    # GET DATA FROM API
    # ============================================================
    api_client_alpha_vantage = APIClientAlphaVantage(session=requests.Session())
    response = api_client_alpha_vantage.fetch_cryptocurrency(url=url, query_params=query_params, headers=headers)

    # ============================================================
    # PREPARE DATA FOR INGESTION
    # ============================================================
    logger.info(f"Preparing data for ingestion into {args.catalog}.{args.schema}.{tbl_nm}")
    payload = response.text
    url = response.url.replace(ALPHA_VANTAGE_API_KEY, "*****")
    hashcode = hashlib.md5(payload.encode("utf-8")).hexdigest()
    ingest_ts = datetime.now(timezone.utc)

    df = spark.createDataFrame(
        data=[
            (args.symbol, args.market, url, response.status_code, response.text, "json", hashcode, ingest_ts),
        ],
        schema=T.StructType(
            [
                T.StructField("symbol", T.StringType(), False),
                T.StructField("market", T.StringType(), False),
                T.StructField("url", T.StringType(), False),
                T.StructField("status_code", T.StringType(), False),
                T.StructField("response", T.StringType(), False),
                T.StructField("format", T.StringType(), False),
                T.StructField("hashcode", T.StringType(), False),
                T.StructField("ingestion_ts", T.TimestampType(), False),
            ]
        ),
    )
    logger.info(f"Preparing data for ingestion into {args.catalog}.{args.schema}.{tbl_nm} completed.")

    # ============================================================
    # WRITE TO TABLE
    # ============================================================
    logger.info(f"Ingesting data into {args.catalog}.{args.schema}.{tbl_nm}")
    df.write.format("delta").mode("append").saveAsTable(f"{args.catalog}.{args.schema}.alpha_vantage_cryptocurrency")
    logger.info(f"Ingesting data into {args.catalog}.{args.schema}.{tbl_nm} completed.")


if __name__ == "__main__":
    main()
