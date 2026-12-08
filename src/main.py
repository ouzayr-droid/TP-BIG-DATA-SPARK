import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, coalesce, trim, try_to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
)


CONF = os.environ.get("APP_CONF", "/opt/project/conf/app.json")


COMMANDES_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_ts", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price_eur", DecimalType(10, 2), True),
    StructField("country", StringType(), True),
    StructField("warehouse_id", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("status", StringType(), True),
])


def build_spark(conf):
    return (
        SparkSession.builder
        .appName(conf["app_name"])
        .config("spark.sql.shuffle.partitions", conf["shuffle_partitions"])
        .getOrCreate()
    )


def ingest_commandes(spark, conf):
    raw_path = f"{conf['bronze_raw_dir']}/commandes"
    output_path = f"{conf['bronze_parquet_dir']}/commandes"

    # Date d'ingestion commune à toute l'exécution
    ingestion_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    print(f"Lecture des commandes depuis : {raw_path}")

    commandes = (
        spark.read
        .option("header", True)
        .schema(COMMANDES_SCHEMA)
        .csv(raw_path)
    )

    # Conversion de la date de commande
    total = commandes.count()
    print(f"Nombre de commandes brutes conservées : {total}")

    # Ajout de la date d'ingestion
    commandes = commandes.withColumn(
        "ingestion_date",
        lit(ingestion_date)
    )

    # Déduplication métier
    commandes = commandes.dropDuplicates(["order_id"])

    total = commandes.count()
    print(f"Nombre de commandes après déduplication : {total}")

    # Écriture Parquet partitionnée
    (
        commandes.write
        .mode("overwrite")
        .partitionBy("ingestion_date")
        .parquet(output_path)
    )

    print(f"Commandes écrites dans : {output_path}")
    print(f"Partition d'ingestion : {ingestion_date}")


def main():
    with open(CONF, encoding="utf-8") as file:
        conf = json.load(file)

    spark = build_spark(conf)

    try:
        ingest_commandes(spark, conf)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
