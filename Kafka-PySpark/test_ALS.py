import os
from pyspark.mllib.recommendation import ALS
from pyspark.sql import SparkSession
from pyspark import SparkContext, SparkConf

spark = SparkSession.builder \
    .appName("ModernExample") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.csv("./game-recommendations-on-steam/recommendations.csv")

rdd = df.rdd

header = rdd.take(1)[0]

ratings = rdd.filter(lambda line: line!=header).map(lambda x: (x[6], x[0], x[5]))

print(ratings.take(10))

model = ALS.train(ratings, rank=5, iterations=10, lambda_=0.1)

print("Training Complete")

test_user_id = 51580
recommendations = model.recommendProducts(test_user_id, 3)
print("推荐结果：")
for r in recommendations:
    print(f"游戏id {r.product} (预测评分：{r.rating:.2f})")


