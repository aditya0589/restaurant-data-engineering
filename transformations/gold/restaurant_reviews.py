from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="workspace.`03_gold`.restaurant_reviews",
    table_properties={"quality": "gold"}
)
def d_restaurant_reviews():

    df_review_stats = (
        spark.table("workspace.`02_silver`.fact_reviews")
        .groupBy("restaurant_id")
        .agg(
            F.countDistinct("review_id").alias("total_reviews"),
            F.round(F.avg("rating"), 2).alias("avg_rating"),

            # Rating distribution
            F.sum(F.when(F.col("rating") == 5, 1).otherwise(0))
                .alias("rating_5_count"),

            F.sum(F.when(F.col("rating") == 4, 1).otherwise(0))
                .alias("rating_4_count"),

            F.sum(F.when(F.col("rating") == 3, 1).otherwise(0))
                .alias("rating_3_count"),

            F.sum(F.when(F.col("rating") == 2, 1).otherwise(0))
                .alias("rating_2_count"),

            F.sum(F.when(F.col("rating") == 1, 1).otherwise(0))
                .alias("rating_1_count"),

            # Sentiment distribution
            F.sum(F.when(F.col("sentiment") == "positive", 1).otherwise(0))
                .alias("sentiment_positive_count"),

            F.sum(F.when(F.col("sentiment") == "negative", 1).otherwise(0))
                .alias("sentiment_negative_count"),

            F.sum(F.when(F.col("sentiment") == "neutral", 1).otherwise(0))
                .alias("sentiment_neutral_count")
        )
    )

    df_restaurant = spark.table(
        "workspace.`02_silver`.dim_restaurants"
    )

    df_restaurant_reviews = (
        df_restaurant.alias("r")
        .join(
            df_review_stats.alias("s"),
            on="restaurant_id",
            how="left"
        )
        .select(
            F.col("r.restaurant_id"),
            F.col("r.name").alias("restaurant_name"),
            F.col("r.city"),

            # Review statistics
            F.coalesce(F.col("s.total_reviews"), F.lit(0))
                .cast("bigint").alias("total_reviews"),

            F.col("s.avg_rating")
                .cast("decimal(10,2)").alias("avg_rating"),

            # Rating statistics
            F.coalesce(F.col("s.rating_5_count"), F.lit(0))
                .cast("bigint").alias("rating_5_count"),

            F.coalesce(F.col("s.rating_4_count"), F.lit(0))
                .cast("bigint").alias("rating_4_count"),

            F.coalesce(F.col("s.rating_3_count"), F.lit(0))
                .cast("bigint").alias("rating_3_count"),

            F.coalesce(F.col("s.rating_2_count"), F.lit(0))
                .cast("bigint").alias("rating_2_count"),

            F.coalesce(F.col("s.rating_1_count"), F.lit(0))
                .cast("bigint").alias("rating_1_count"),

            # Sentiment statistics
            F.coalesce(F.col("s.sentiment_positive_count"), F.lit(0))
                .cast("bigint").alias("sentiment_positive_count"),

            F.coalesce(F.col("s.sentiment_neutral_count"), F.lit(0))
                .cast("bigint").alias("sentiment_neutral_count"),

            F.coalesce(F.col("s.sentiment_negative_count"), F.lit(0))
                .cast("bigint").alias("sentiment_negative_count")
        )
    )

    return df_restaurant_reviews