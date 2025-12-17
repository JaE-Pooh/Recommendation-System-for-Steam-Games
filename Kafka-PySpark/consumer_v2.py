from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, desc, avg, sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, BooleanType, DoubleType, LongType

# Kafka & Mongo 配置
KAFKA_BOOTSTRAP_SERVERS = "kafka1:19092"
MONGO_DB = "steam_rec"

# 定义不同统计数据的MongoDB集合
MONGO_COLLECTIONS = {
    "popular_games": f"mongodb://mongo1:27017/{MONGO_DB}.popular_games",
    "active_users": f"mongodb://mongo1:27017/{MONGO_DB}.active_users",
    "average_hours": f"mongodb://mongo1:27017/{MONGO_DB}.average_hours",
    "recommendation_rate": f"mongodb://mongo1:27017/{MONGO_DB}.recommendation_rate",
}

def get_spark_session():
    return SparkSession.builder \
        .appName("SteamRecStreaming") \
        .config("spark.mongodb.output.uri", MONGO_COLLECTIONS["popular_games"]) \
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
        .withColumnRenamed("count", "review_count") \
        .orderBy(desc("review_count")) \
        .limit(20)

    active_users = rec_parsed \
        .groupBy("user_id") \
        .count() \
        .withColumnRenamed("count", "user_count") \
        .orderBy(desc("user_count")) \
        .limit(20)

    # 游戏平均游玩时长统计
    average_hours = rec_parsed \
        .groupBy("app_id") \
        .agg(avg("hours").alias("avg_hours")) \
        .orderBy(desc("avg_hours")) \
        .limit(20)

    # 游戏推荐率统计（只统计有100条评价以上的游戏）
    recommendation_rate = rec_parsed \
        .groupBy("app_id") \
        .agg(
            count("*").alias("total_reviews"),
            sum(col("is_recommended").cast("int")).alias("recommended_count")
        ) \
        .withColumn("recommendation_rate", col("recommended_count") / col("total_reviews")) \
        .where(col("total_reviews") > 100) \
        .orderBy(desc("recommendation_rate")) \
        .limit(20)

    # 将所有统计数据写入 MongoDB
    # 通用的MongoDB写入函数
    def write_mongo_collection(collection_uri):
        def write_mongo(batch_df, batch_id):
            count = batch_df.count()
            print(f"DEBUG: Processing Batch {batch_id}, Collection: {collection_uri}, Count: {count}")
            if count > 0:
                try:
                    batch_df.write \
                        .format("mongo") \
                        .mode("overwrite") \
                        .option("uri", collection_uri) \
                        .save()
                    print(f"DEBUG: Batch {batch_id} written to MongoDB collection {collection_uri} successfully")
                except Exception as e:
                    print(f"ERROR: Failed to write batch {batch_id} to MongoDB: {e}")
            else:
                print(f"DEBUG: Batch {batch_id} is empty, skipping write")
        return write_mongo

    # 为每个统计创建写入流
    query_popular_games = popular_games.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_mongo_collection(MONGO_COLLECTIONS["popular_games"])) \
        .trigger(processingTime='10 seconds') \
        .start()

    query_active_users = active_users.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_mongo_collection(MONGO_COLLECTIONS["active_users"])) \
        .trigger(processingTime='10 seconds') \
        .start()

    query_average_hours = average_hours.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_mongo_collection(MONGO_COLLECTIONS["average_hours"])) \
        .trigger(processingTime='10 seconds') \
        .start()

    query_recommendation_rate = recommendation_rate.writeStream \
        .outputMode("complete") \
        .foreachBatch(write_mongo_collection(MONGO_COLLECTIONS["recommendation_rate"])) \
        .trigger(processingTime='10 seconds') \
        .start()

    # 等待所有流处理完成
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    process_stream()
