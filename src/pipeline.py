"""
Pipeline N3 - Brazilian E-Commerce Public Dataset by Olist
CSV -> Spark DataFrames -> validação/limpeza -> Parquet -> MongoDB.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable

from dotenv import load_dotenv
from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType

load_dotenv()

DATA_DIR = Path(os.getenv("DATA_DIR", "data/raw"))
PARQUET_DIR = Path(os.getenv("PARQUET_DIR", "data/processed"))
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "olist_n3")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")

CSV_FILES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "categories": "product_category_name_translation.csv",
}

def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Olist-N3-Ingestion-Pipeline")
        .master(SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

def read_csvs(spark: SparkSession) -> dict[str, DataFrame]:
    missing = [name for name in CSV_FILES.values() if not (DATA_DIR / name).exists()]
    if missing:
        raise FileNotFoundError(
            f"Arquivos CSV não encontrados em {DATA_DIR.resolve()}: {missing}. "
            "Extraia o ZIP do Kaggle nessa pasta."
        )
    # Lê inicialmente como texto para preservar IDs e CEPs com zeros à esquerda.
    return {
        key: spark.read.option("header", True).option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE").csv(str(DATA_DIR / filename))
        for key, filename in CSV_FILES.items()
    }

def clean_data(d: dict[str, DataFrame]) -> dict[str, DataFrame]:
    # Remove linhas totalmente duplicadas e registros sem chaves essenciais.
    for key in ("orders", "customers", "items", "payments", "reviews",
                "products", "sellers", "geolocation", "categories"):
        d[key] = d[key].dropDuplicates()

    d["orders"] = (
        d["orders"]
        .filter(F.col("order_id").isNotNull() & F.col("customer_id").isNotNull())
        .withColumn("order_purchase_timestamp", F.to_timestamp("order_purchase_timestamp"))
        .withColumn("order_approved_at", F.to_timestamp("order_approved_at"))
        .withColumn("order_delivered_carrier_date", F.to_timestamp("order_delivered_carrier_date"))
        .withColumn("order_delivered_customer_date", F.to_timestamp("order_delivered_customer_date"))
        .withColumn("order_estimated_delivery_date", F.to_timestamp("order_estimated_delivery_date"))
    )
    d["items"] = (
        d["items"]
        .filter(F.col("order_id").isNotNull() & F.col("order_item_id").isNotNull())
        .withColumn("order_item_id", F.col("order_item_id").cast(IntegerType()))
        .withColumn("price", F.col("price").cast(DoubleType()))
        .withColumn("freight_value", F.col("freight_value").cast(DoubleType()))
        .filter((F.col("price") >= 0) & (F.col("freight_value") >= 0))
    )
    d["payments"] = (
        d["payments"]
        .filter(F.col("order_id").isNotNull())
        .withColumn("payment_sequential", F.col("payment_sequential").cast(IntegerType()))
        .withColumn("payment_installments", F.col("payment_installments").cast(IntegerType()))
        .withColumn("payment_value", F.col("payment_value").cast(DoubleType()))
    )
    d["reviews"] = (
        d["reviews"]
        .filter(F.col("order_id").isNotNull())
        .withColumn("review_score", F.col("review_score").cast(IntegerType()))
        .filter(F.col("review_score").between(1, 5))
    )
    d["products"] = (
        d["products"]
        .withColumn("product_name_lenght", F.col("product_name_lenght").cast(IntegerType()))
        .withColumn("product_description_lenght", F.col("product_description_lenght").cast(IntegerType()))
        .withColumn("product_photos_qty", F.col("product_photos_qty").cast(IntegerType()))
        .withColumn("product_weight_g", F.col("product_weight_g").cast(DoubleType()))
        .withColumn("product_length_cm", F.col("product_length_cm").cast(DoubleType()))
        .withColumn("product_height_cm", F.col("product_height_cm").cast(DoubleType()))
        .withColumn("product_width_cm", F.col("product_width_cm").cast(DoubleType()))
    )
    # Normaliza os prefixos de CEP como texto de cinco caracteres.
    for key in ("customers", "sellers", "geolocation"):
        if "zip_code_prefix" in d[key].columns:
            d[key] = d[key].withColumn(
                "zip_code_prefix",
                F.lpad(F.col("zip_code_prefix").cast("string"), 5, "0")
            )
    if "geolocation_lat" in d["geolocation"].columns:
        d["geolocation"] = (
            d["geolocation"]
            .withColumn("geolocation_lat", F.col("geolocation_lat").cast(DoubleType()))
            .withColumn("geolocation_lng", F.col("geolocation_lng").cast(DoubleType()))
        )
    return d

def save_parquet(d: dict[str, DataFrame]) -> None:
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)
    for name, df in d.items():
        df.write.mode("overwrite").parquet(str(PARQUET_DIR / name))
    print(f"[OK] Camada Parquet gravada em: {PARQUET_DIR.resolve()}")

def _write_collection(collection, df: DataFrame, id_field: str, batch_size: int = 1000) -> int:
    # A coleção é recriada a cada execução para evitar duplicação em demonstrações.
    collection.delete_many({})
    batch = []
    count = 0
    for row in df.toLocalIterator():
        doc = row.asDict(recursive=True)
        identifier = doc.pop(id_field, None)
        if identifier is None:
            continue
        doc["_id"] = identifier
        batch.append(ReplaceOne({"_id": identifier}, doc, upsert=True))
        if len(batch) >= batch_size:
            collection.bulk_write(batch, ordered=False)
            count += len(batch)
            batch = []
    if batch:
        collection.bulk_write(batch, ordered=False)
        count += len(batch)
    return count

def build_mongo_frames(d: dict[str, DataFrame]) -> dict[str, DataFrame]:
    orders = d["orders"].alias("o")
    customers = d["customers"].select(
        "customer_id", "customer_unique_id", "customer_zip_code_prefix",
        "customer_city", "customer_state"
    ).alias("c")

    # Filhos incorporados ao documento de pedido conforme o modelo da N2.
    item_docs = d["items"].groupBy("order_id").agg(
        F.sort_array(F.collect_list(F.struct(
            F.col("order_item_id").alias("order_item_id"),
            F.col("product_id").alias("product_id"),
            F.col("seller_id").alias("seller_id"),
            F.col("shipping_limit_date").alias("shipping_limit_date"),
            F.col("price").alias("price"),
            F.col("freight_value").alias("freight_value")
        ))).alias("items")
    )
    payment_docs = d["payments"].groupBy("order_id").agg(
        F.collect_list(F.struct(
            "payment_sequential", "payment_type", "payment_installments", "payment_value"
        )).alias("payments")
    )
    review_docs = d["reviews"].groupBy("order_id").agg(
        F.collect_list(F.struct(
            "review_id", "review_score", "review_comment_title",
            "review_comment_message", "review_creation_date", "review_answer_timestamp"
        )).alias("reviews")
    )

    order_docs = (
        orders.join(customers, "customer_id", "left")
        .join(item_docs, "order_id", "left")
        .join(payment_docs, "order_id", "left")
        .join(review_docs, "order_id", "left")
        .select(
            F.col("order_id"),
            F.col("customer_id"),
            F.col("customer_unique_id"),
            F.col("customer_zip_code_prefix").alias("customer_zip_prefix"),
            F.col("customer_city"),
            F.col("customer_state"),
            F.col("order_status"),
            F.col("order_purchase_timestamp"),
            F.col("order_approved_at"),
            F.col("order_delivered_carrier_date"),
            F.col("order_delivered_customer_date"),
            F.col("order_estimated_delivery_date"),
            F.coalesce("items", F.array()).alias("items"),
            F.coalesce("payments", F.array()).alias("payments"),
            F.coalesce("reviews", F.array()).alias("reviews")
        )
    )

    # Cadastro lógico: vários customer_id podem representar o mesmo consumidor.
    customer_docs = (
        d["customers"].groupBy("customer_unique_id")
        .agg(
            F.collect_set("customer_id").alias("customer_ids"),
            F.first("customer_zip_code_prefix", ignorenulls=True).alias("zip_prefix"),
            F.first("customer_city", ignorenulls=True).alias("city"),
            F.first("customer_state", ignorenulls=True).alias("state")
        )
        .filter(F.col("customer_unique_id").isNotNull())
    )

    product_docs = (
        d["products"].join(d["categories"], "product_category_name", "left")
        .select(
            "product_id",
            F.coalesce("product_category_name_english", "product_category_name").alias("category"),
            "product_name_lenght", "product_description_lenght", "product_photos_qty",
            "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"
        )
        .filter(F.col("product_id").isNotNull())
    )
    seller_docs = d["sellers"].select(
        F.col("seller_id"), F.col("seller_zip_code_prefix").alias("zip_prefix"),
        F.col("seller_city").alias("city"), F.col("seller_state").alias("state")
    ).filter(F.col("seller_id").isNotNull())

    # Geolocalização agregada por prefixo de CEP, com amostra de coordenadas únicas.
    geo_docs = (
        d["geolocation"]
        .filter(F.col("geolocation_zip_code_prefix").isNotNull())
        .groupBy(F.col("geolocation_zip_code_prefix").alias("zip_prefix"))
        .agg(
            F.first("geolocation_city", ignorenulls=True).alias("city"),
            F.first("geolocation_state", ignorenulls=True).alias("state"),
            F.slice(
                F.collect_set(F.struct("geolocation_lat", "geolocation_lng")), 1, 20
            ).alias("coordinates")
        )
    )
    return {
        "orders": order_docs,
        "customers": customer_docs,
        "products": product_docs,
        "sellers": seller_docs,
        "geolocations": geo_docs,
    }

def run() -> None:
    spark = create_spark()
    client = None
    try:
        print("[1/5] Lendo os nove CSVs...")
        raw = read_csvs(spark)
        print("[2/5] Validando e tratando os dados...")
        clean = clean_data(raw)
        print("[3/5] Gravando camada Parquet...")
        save_parquet(clean)
        print("[4/5] Construindo agregados MongoDB...")
        mongo_frames = build_mongo_frames(clean)
        print("[5/5] Carregando coleções no MongoDB...")
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        client.admin.command("ping")
        db = client[MONGO_DB]
        for name, df in mongo_frames.items():
            total = _write_collection(db[name], df, {
                "orders": "order_id",
                "customers": "customer_unique_id",
                "products": "product_id",
                "sellers": "seller_id",
                "geolocations": "zip_prefix",
            }[name])
            print(f"[OK] {name}: {total:,} documentos")
        # Índices para consultas demonstrativas.
        db.orders.create_index("customer_unique_id")
        db.orders.create_index("order_status")
        db.orders.create_index("order_purchase_timestamp")
        db.orders.create_index("items.product_id")
        print("[SUCESSO] Pipeline finalizado.")
    finally:
        if client:
            client.close()
        spark.stop()

if __name__ == "__main__":
    run()
