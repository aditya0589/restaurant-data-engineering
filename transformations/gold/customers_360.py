from pyspark.sql.functions import *
from pyspark.sql.window import Window
from pyspark import pipelines as dp

@dp.materialized_view(
    name="workspace.03_gold.customer_360",
    table_properties={'quality': 'gold'}
)
def customer_360():
    df_order_stats = (
        spark.table('workspace.02_silver.fact_orders')
        .groupBy("customer_id")
        .agg(
            countDistinct('order_id').alias('total_orders'),
            sum('total_amount').alias('lifetime_spend'),
            round(avg('total_amount'),2).alias('avg_order_value'),
            max('order_date').alias('last_order_date')
        )
        .withColumn('loyalty_tier', when(col('lifetime_spend') >= 5000, 'platinum')
        .when(col('lifetime_spend') >= 2000, 'gold')
        .when(col('lifetime_spend') >= 1000, 'silver').otherwise('bronze'))
    )

    df_review_stats = (
        spark.table('workspace.02_silver.fact_reviews')
        .groupBy('customer_id')
        .agg(
            countDistinct('review_id').alias('total_reviews'),
            round(avg('rating'),2).alias('avg_rating_given'),

        )
    )

    df_orders = spark.table('workspace.02_silver.fact_orders')
    df_restaurants = spark.table('workspace.02_silver.dim_restaurants')
    df_fav_restaurant = (
        df_orders.join(df_restaurants, on='restaurant_id')
        .groupBy('customer_id', 'restaurant_id', 'name')
        .agg(
            count('order_id').alias('order_ct')
        )
        .withColumn('rn', row_number().over(Window.partitionBy('customer_id').orderBy(desc('order_ct'))))
        .filter(col('rn') == 1)
        .drop('rn')
        .select('customer_id', col('name').alias('restaurant_name'))
    )

    df_fact_order_items = spark.table('workspace.02_silver.fact_items')

    df_fav_item = (
        df_orders.join(df_fact_order_items, on='order_id')
        .groupBy('customer_id', 'item_name')
        .agg(
            sum('quantity').alias('item_quantity')
        )
        .withColumn('rn', row_number().over(Window.partitionBy('customer_id').orderBy(desc('item_quantity'))))
        .filter(col('rn') == 1)
        .drop('rn')
        .select('customer_id', 'item_name')
    )

    df_c360 = (
        spark.table('workspace.02_silver.dim_customers')
        .join(df_order_stats, on='customer_id', how="left")
        .join(df_review_stats, on='customer_id', how="left")
        .join(df_fav_restaurant, on='customer_id', how='left')
        .join(df_fav_item, on='customer_id', how='left')
        .select(
            'customer_id',
            col('name').alias('customer_name'),
            "email",
            'city',
            "join_date",
            "loyalty_tier",
            coalesce('total_orders', lit(0)).alias('total_orders'),
            coalesce('lifetime_spend', lit(0)).cast("Decimal(10,2)").alias('lifetime_spend'),
            coalesce('avg_order_value', lit(0)).cast("Decimal(10,2)").alias('avg_order_value'),
            "last_order_date",

            coalesce(col('avg_rating_given'), lit(0)).cast('Decimal(10,2)').alias('avg_rating_given'),
            coalesce('total_reviews', lit(0)).cast("Decimal(10,2)").alias('total_reviews'),

            col("restaurant_name").alias('favorite_restaurant'),
            col('item_name').alias('favorite_item'),

            when(col('lifetime_spend') >= 5000, True).otherwise(False).alias('is_vip')

        )
    )

    return df_c360