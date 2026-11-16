"""Configuration partagée par tous les jobs Spark (Delta Lake, Kafka, JDBC)."""
import hashlib
import hmac
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, functions as F, types as T

LAKE = os.getenv("LAKEHOUSE_PATH", "/data/lakehouse")
MODEL_PATH = os.getenv("MODEL_PATH", "/data/models")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
JDBC_URL = os.getenv("SERVING_JDBC_URL", "jdbc:postgresql://postgres:5432/serving")
JDBC_PROPS = {"user": "etl_writer", "password": os.getenv("ETL_WRITER_PASSWORD", "etl_writer_pwd"),
              "driver": "org.postgresql.Driver"}
EXPORT = os.getenv("EXPORT_TO_POSTGRES", "true").lower() == "true"
SALT = os.getenv("PSEUDO_SALT", "change-me-rgpd-salt")


def path(layer, table):
    return f"{LAKE}/{layer}/{table}"


def checkpoint(name):
    return f"{LAKE}/_checkpoints/{name}"


def get_spark(app):
    pkgs = []
    if os.getenv("SPARK_NO_KAFKA") != "1":
        pkgs += ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3", "org.postgresql:postgresql:42.7.4"]
    builder = (SparkSession.builder.appName(app)
               .master(os.getenv("SPARK_MASTER", "local[*]"))
               .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false"))
    spark = configure_spark_with_delta_pip(builder, extra_packages=pkgs).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------- RGPD
def pseudonymize_col(col):
    """HMAC-SHA256 salé : identifiant stable mais non réversible sans le sel."""
    return F.sha2(F.concat(F.lit(SALT), F.col(col).cast("string")), 256)


def pseudonymize_value(v):
    return hashlib.sha256((SALT + str(v)).encode()).hexdigest()


# ---------------------------------------------------------------- Schémas
TX_SCHEMA = T.StructType([
    T.StructField("transaction_id", T.StringType()), T.StructField("card_id", T.StringType()),
    T.StructField("customer_id", T.IntegerType()), T.StructField("merchant_id", T.IntegerType()),
    T.StructField("amount", T.DoubleType()), T.StructField("currency", T.StringType()),
    T.StructField("event_ts", T.StringType()), T.StructField("channel", T.StringType()),
    T.StructField("country", T.StringType()), T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()), T.StructField("device_id", T.StringType()),
    T.StructField("ip_country", T.StringType()), T.StructField("is_fraud", T.IntegerType()),
    T.StructField("fraud_scenario", T.StringType()),
])

CUSTOMER_SCHEMA = T.StructType([
    T.StructField("customer_id", T.IntegerType()), T.StructField("first_name", T.StringType()),
    T.StructField("last_name", T.StringType()), T.StructField("email", T.StringType()),
    T.StructField("phone", T.StringType()), T.StructField("iban", T.StringType()),
    T.StructField("birth_date", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("home_lat", T.DoubleType()), T.StructField("home_lon", T.DoubleType()),
    T.StructField("segment", T.StringType()), T.StructField("consent_marketing", T.BooleanType()),
    T.StructField("updated_at", T.StringType()),
    T.StructField("__op", T.StringType()), T.StructField("__source_ts_ms", T.LongType()),
    T.StructField("__deleted", T.StringType()),
])

MERCHANT_SCHEMA = T.StructType([
    T.StructField("merchant_id", T.IntegerType()), T.StructField("name", T.StringType()),
    T.StructField("mcc_category", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("country", T.StringType()), T.StructField("risk_level", T.StringType()),
    T.StructField("__op", T.StringType()), T.StructField("__source_ts_ms", T.LongType()),
    T.StructField("__deleted", T.StringType()),
])


def haversine_km(lat1, lon1, lat2, lon2):
    r = F.lit(6371.0)
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return 2 * r * F.asin(F.sqrt(a))


def write_pg(df, table, mode="overwrite"):
    if not EXPORT:
        print(f"[export désactivé] {table}")
        return
    (df.write.mode(mode).option("truncate", "true")
       .jdbc(JDBC_URL, table, properties=JDBC_PROPS))
    print(f"[export] {table} -> Postgres serving")
