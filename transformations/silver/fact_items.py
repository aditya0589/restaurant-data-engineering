from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import pipelines as dp

@dp.table(name='workspace.02_silver.fact_items', table_properties={"quality": 'silver'})

@dp.expect_all_or_drop(
    {
        "valid_item_id": "item_id IS NOT NULL",
        "valid_restaurant_id": "restaurant_id IS NOT NULL",
        "valid_order_id": "order_id IS NOT NULL",
        "valid_order_timestamp": "order_timestamp IS NOT NULL",
        "valid_order_date": "order_date IS NOT NULL",
        "valid_item_name": "item_name IS NOT NULL",
        "valid_quantity": "quantity > 0",
        "valid_subtotal": "subtotal > 0"
    }
)
def items():
    items_schema = ArrayType(
        StructType(
            [
                StructField('item_id', StringType()),
                StructField('name', StringType()),
                StructField('category', StringType()),
                StructField('quantity', IntegerType()),
                StructField('unit_price', DecimalType(10,2)),
                StructField('subtotal', DecimalType(10,2))
            ]
        )
    )

    items_df = (
        spark.table('workspace.01_bronze.orders')
        .withColumn('items_parsed', from_json(col('items'), items_schema))
        .withColumn('item', explode(col('items_parsed')))
        .withColumn('order_date', to_date(col('order_timestamp')))
    )

    fact_items_df = items_df.select(
        "order_id",
        col("item.item_id").alias('item_id'),
        "restaurant_id",
        "order_timestamp",
        "order_date",
        col('item.name').alias('item_name'),
        col('item.category').alias('catefory'),
        col('item.quantity').alias('quantity'),
        col('item.unit_price').alias('unit_price'),
        col('item.subtotal').alias('subtotal')
    )

    return fact_items_df

