import redis

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    window,
    expr,
    sum as spark_sum,
    max as spark_max,
    min as spark_min,
    to_timestamp,
    struct,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    BooleanType,
)

def process_partition_to_redis(partition):
    """
    runs on Spark executor partitions.
    each partition creates one Redis connection 
    and uses pipelining to efficiently write OHLCV/VWAP records.
    redis keys are deterministic: ohlcv_vwap:{symbol}:{window_start}
    therefore, writing the same window again overwrites the existing Redis record
    instead of creating a duplicate.
    """

    client = redis.Redis(
        host="localhost",
        port=6379,
        db=0,
        decode_responses=True,
    )

    pipeline = client.pipeline()

    try:
        for row in partition:
            window_start = row["window"]["start"].strftime("%Y%m%d%H%M%S")
            symbol = row["symbol"]
            key = f"ohlcv_vwap:{symbol}:{window_start}"
            data = {
                "open": float(row["open"])
                if row["open"] is not None else 0.0,

                "high": float(row["high"])
                if row["high"] is not None else 0.0,

                "low": float(row["low"])
                if row["low"] is not None else 0.0,

                "close": float(row["close"])
                if row["close"] is not None else 0.0,

                "volume": float(row["volume"])
                if row["volume"] is not None else 0.0,

                "vwap": float(row["vwap"])
                if row["vwap"] is not None else 0.0,
            }
            pipeline.hset(
                key,
                mapping=data
            )
            pipeline.expire(
                key,
                86400
            )

        pipeline.execute()

    finally:
        client.close()


def write_to_redis(df, epoch_id):
    """
    fr each callback,
    redis writes happen on spark executors rather than collecting the entire DF on the driver.
    """
    df.rdd.foreachPartition(process_partition_to_redis)


def create_spark_session():

    return (
        SparkSession.builder
        .appName("MarketDataStreaming")
        .config(
            "spark.jars.packages",
            ",".join([
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0-preview5",
                "org.apache.hadoop:hadoop-aws:3.4.3",
                "com.amazonaws:aws-java-sdk-bundle:1.12.262",
            ])
        )
        .config("spark.hadoop.fs.s3a.endpoint","http://localhost:9000")
        .config("spark.hadoop.fs.s3a.access.key","admin")
        .config("spark.hadoop.fs.s3a.secret.key","password123")
        .config("spark.hadoop.fs.s3a.path.style.access","true")
        .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled","false")
        .config("spark.sql.shuffle.partitions","8")
        .getOrCreate()
    )


def main():

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("trade_id",StringType(),True),
        StructField("symbol",StringType(),True),
        StructField("price",DoubleType(),True),
        StructField("quantity",DoubleType(),True),
        StructField("timestamp",LongType(),True),
        StructField("is_buyer_maker",BooleanType(),True),
    ])

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers","localhost:29092")
        .option("subscribe","market-ticks-raw")
        .option("startingOffsets","latest")
        .load()
    )

    parsed_df = (
        kafka_df
        .selectExpr("CAST(value AS STRING) AS value")
        .select(from_json(col("value"),schema).alias("data"))
        .select("data.*")
        .withColumn("trade_time",to_timestamp(col("timestamp") / 1000))
    )

    deduped_df = (
        parsed_df
        .withWatermark("trade_time","1 minute")
        .dropDuplicates(["trade_id"])
    )

    parsed_df_with_time_price = (
        deduped_df
        .withColumn("time_price",struct(col("trade_time"),col("price")))
    )

    agg_df = (
        parsed_df_with_time_price
        .groupBy(window(col("trade_time"),"1 minute"),col("symbol"))
        .agg(
            spark_min("time_price")
            .getItem("price")
            .alias("open"),
            spark_max("price")
            .alias("high"),
            spark_min("price")
            .alias("low"),
            spark_max("time_price")
            .getItem("price")
            .alias("close"),
            spark_sum("quantity")
            .alias("volume"),
            # VWAP=SUM(price × quantity)
            (spark_sum(expr("price * quantity"))/spark_sum("quantity"))
            .alias("vwap"),
        )
    )


    query_redis = (
        agg_df
        .writeStream
        .foreachBatch(write_to_redis)
        .option("checkpointLocation","s3a://market-data-lakehouse/checkpoints/redis_agg/")
        .outputMode("update")
        .start()
    )

    raw_with_partitions = (
        parsed_df
        .withColumn("year",expr("year(trade_time)"))
        .withColumn("month",expr("month(trade_time)"))
        .withColumn("day",expr("day(trade_time)"))
        .withColumn("hour", expr("hour(trade_time)"))
    )

    query_minio = (
        raw_with_partitions
        .repartition(1,"symbol","year","month","day","hour")
        .writeStream
        .format("parquet")
        .trigger(processingTime="1 minute")
        .option("path","s3a://market-data-lakehouse/raw/")
        .option("checkpointLocation","s3a://market-data-lakehouse/checkpoints/raw/")
        .partitionBy("symbol","year","month","day","hour")
        .outputMode("append")
        .start()
    )

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()