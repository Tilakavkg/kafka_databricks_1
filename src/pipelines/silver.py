import dlt
from pyspark.sql.functions import col, from_json, to_timestamp, to_date
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

order_schema = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("amount", DoubleType()),
    StructField("status", StringType()),
    StructField("event_ts", StringType()),
])

BUCKET = "s3://<your-bucket>/dimensions"


@dlt.table(name="customers_silver", comment="Cleaned customer dimension")
@dlt.expect_or_drop("customer_id_present", "customer_id IS NOT NULL")
def customers_silver():
    return (
        spark.read.csv(f"s3://tilaka-kafka-databricks-practice/dimensions/customers/", header=True)
        .withColumn("signup_date", to_date(col("signup_date")))
    )


@dlt.table(name="products_silver", comment="Cleaned product dimension")
@dlt.expect_or_drop("product_id_present", "product_id IS NOT NULL")
def products_silver():
    return (
        spark.read.csv(f"s3://tilaka-kafka-databricks-practice/dimensions/products/", header=True)
        .withColumn("unit_price", col("unit_price").cast("double"))
    )


@dlt.table(name="orders_silver", comment="Parsed, validated, deduplicated orders")
@dlt.expect_or_drop("order_id_present", "order_id IS NOT NULL")
@dlt.expect_or_drop("amount_present", "amount IS NOT NULL")
def orders_silver():
    parsed = (
        dlt.read_stream("orders_bronze")
        .select(from_json(col("value"), order_schema).alias("o"))
        .select("o.*")
        .withColumn("event_ts", to_timestamp(col("event_ts")))
    )
    return (
        parsed
        .withWatermark("event_ts", "3 days")
        .dropDuplicates(["order_id", "event_ts"])
    )


@dlt.table(name="orders_enriched", comment="Orders joined to customers and products")
@dlt.expect_or_drop("known_customer", "customer_name IS NOT NULL")
@dlt.expect_or_drop("known_product", "product_name IS NOT NULL")
def orders_enriched():
    customers = dlt.read("customers_silver").select(
        "customer_id", col("name").alias("customer_name"), "city", "state", "segment"
    )
    products = dlt.read("products_silver").select(
        "product_id", "product_name", "category", "brand"
    )
    return (
        dlt.read_stream("orders_silver")
        .join(customers, "customer_id", "left")
        .join(products, "product_id", "left")
    )