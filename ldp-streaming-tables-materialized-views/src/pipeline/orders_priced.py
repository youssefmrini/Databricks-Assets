from pyspark import pipelines as dp
from pyspark.sql import functions as fn


@dp.table(comment="Orders priced using the product category available when each row is processed")
def orders_priced():
    """Preserve ingestion-time categories rather than rejoining old orders."""
    orders = spark.readStream.table("orders_bronze")
    products = spark.read.table("products")
    return orders.join(products, "product_id", "inner").select(
        "order_id", "product_id", "quantity", "source_batch", "category",
        (fn.col("quantity") * fn.col("price")).alias("amount"),
    )
