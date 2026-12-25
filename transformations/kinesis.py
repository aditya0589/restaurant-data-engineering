from pyspark import pipelines as dp
from pyspark.sql.types import *
from pyspark.sql.functions import *


item_schema = StructType([
    StructField("item_id", StringType()),
    StructField("name", StringType()),
    StructField("category", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("subtotal", DoubleType())
])


orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_type", StringType()),
    StructField("items", ArrayType(item_schema)),
    StructField("total_amount", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("order_status", StringType()),
    StructField("created_at", StringType())
])


@dp.table(
    name="workspace.01_bronze.orders",
    table_properties={"quality": "bronze"}
)
def orders():

    df_raw = (
        spark.readStream
        .table("workspace.`00_landing`.kinesis_test")
    )

    df_parsed = (
        df_raw
        .withColumn(
            "value_str",
            col("data").cast("string")
        )
        .withColumn(
            "payload",
            from_json("value_str", orders_schema)
        )
        .select(
            col("payload.order_id").alias("order_id"),
            col("payload.timestamp").cast("timestamp").alias("order_timestamp"),
            col("payload.restaurant_id").alias("restaurant_id"),
            col("payload.customer_id").alias("customer_id"),
            col("payload.order_type").alias("order_type"),
            to_json(col("payload.items")).alias("items"),
            col("payload.total_amount").cast("decimal(12,2)").alias("total_amount"),
            col("payload.payment_method").alias("payment_method"),
            col("payload.order_status").alias("order_status"),
            col("payload.created_at").cast("timestamp").alias("created_at"),
            col("approximateArrivalTimestamp").alias("updated_at"),
        )
    )

    return df_parsed