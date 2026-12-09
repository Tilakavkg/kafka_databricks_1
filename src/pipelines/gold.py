import dlt
from pyspark.sql.functions import col, count, countDistinct, sum as _sum, to_date


def _valid_orders():
    return dlt.read("orders_enriched").filter(col("status") != "cancelled")


@dlt.table(name="daily_revenue_gold", comment="Orders and revenue per day")
def daily_revenue_gold():
    return (
        _valid_orders()
        .groupBy(to_date("event_ts").alias("order_date"))
        .agg(
            count("order_id").alias("orders"),
            _sum("amount").alias("revenue"),
            countDistinct("customer_id").alias("customers"),
        )
    )


@dlt.table(name="category_revenue_gold", comment="Revenue by product category")
def category_revenue_gold():
    return (
        _valid_orders()
        .groupBy("category")
        .agg(count("order_id").alias("orders"), _sum("amount").alias("revenue"))
    )


@dlt.table(name="top_customers_gold", comment="Customer spend ranking")
def top_customers_gold():
    return (
        _valid_orders()
        .groupBy("customer_id", "customer_name", "city")
        .agg(count("order_id").alias("orders"), _sum("amount").alias("total_spent"))
    )