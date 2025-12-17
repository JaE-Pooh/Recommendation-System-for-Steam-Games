from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, desc
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, DoubleType, LongType

# Kafka & Mongo 配置
KAFKA_BOOTSTRAP_SERVERS = "kafka1:19092"
MONGO_URI = "mongodb://mongo1:27017/steam_rec.popular_games"

def get_spark_session():
    return SparkSession.builder \
        .appName("SteamRecStreaming") \
        .config("spark.mongodb.output.uri", MONGO_URI) \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.mongodb.spark:mongo-spark-connector_2.12:3.0.1") \
        .getOrCreate()

def process_stream():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("ERROR")

    # 1. 定义 Schema
    # Users Schema
    users_schema = StructType([
        StructField("user_id", StringType(), True),
        StructField("products", LongType(), True),
        StructField("reviews", LongType(), True)
    ])

    # Recommendations Schema
    rec_schema = StructType([
        StructField("app_id", LongType(), True),
        StructField("helpful", LongType(), True),
        StructField("funny", LongType(), True),
        StructField("date", StringType(), True),
        StructField("is_recommended", BooleanType(), True),
        StructField("hours", DoubleType(), True),
        StructField("user_id", StringType(), True),
        StructField("review_id", StringType(), True)
    ])

    # 2. 读取 Kafka 流
    # 读取 Users
    users_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", "steam_users") \
        .option("startingOffsets", "earliest") \
        .load()

    # 读取 Recommendations
    rec_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", "steam_recommendations") \
        .option("startingOffsets", "earliest") \
        .load()

    # 3. 解析 JSON
    users_parsed = users_df.select(from_json(col("value").cast("string"), users_schema).alias("data")).select("data.*")
    rec_parsed = rec_df.select(from_json(col("value").cast("string"), rec_schema).alias("data")).select("data.*")

    # 4. 业务逻辑 A: 数据落库 (Parquet) - 供成员 B 训练模型
    # 使用 checkpoint 确保容错
    query_users = users_parsed.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "/home/work/Data/processed/users") \
        .option("checkpointLocation", "/home/work/Data/checkpoints/users") \
        .start()

    query_rec = rec_parsed.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", "/home/work/Data/processed/recommendations") \
        .option("checkpointLocation", "/home/work/Data/checkpoints/recommendations") \
        .start()

    # 5. 业务逻辑 B: 实时统计热门游戏 (最近数据) - 供成员 C 展示
    # 计算热门游戏、活跃用户、好评游戏等
    
    popular_games = rec_parsed \
        .groupBy("app_id") \
        .count() \
        .orderBy(desc("count")) \
        .limit(20)

    active_users = rec_parsed \
        .groupBy("user_id") \
        .count() \
        .orderBy(desc("count")) \
        .limit(20)

    best_games = rec_parsed \
        .filter(col("is_recommended") == True) \
        .groupBy("app_id") \
        .count() \
        .orderBy(desc("count")) \
        .limit(20)
        

    # 将热门榜单写入 MongoDB
    # 注意: writeStream 不直接支持 foreachBatch 写入 Mongo (在某些版本)，或者使用 format("mongo")
    # 这里使用 foreachBatch 来实现自定义写入逻辑
    def write_mongo(batch_df, batch_id):
        count = batch_df.count()
        print(f"DEBUG: Processing Batch {batch_id}, Count: {count}")
        if count > 0:
            try:
                batch_df.write \
                    .format("mongo") \
                    .mode("overwrite") \
                    .option("uri", MONGO_URI) \
                    .save()
                print(f"DEBUG: Batch {batch_id} written to MongoDB successfully")
            except Exception as e:
                print(f"ERROR: Failed to write batch {batch_id} to MongoDB: {e}")
        else:
            print(f"DEBUG: Batch {batch_id} is empty, skipping write")

    query_stats = popular_games.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_mongo) \
        .trigger(processingTime='10 seconds') \
        .start()
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    process_stream()
