# Recommendation System for Steam Games

0. download Kaggle data into a folder named `Data`

1. build docker containers
```bash
docker-compose -f kafka-pyspark.yml up -d
```

2. send 1000000 recommendation data to kafka
```bash
docker exec pyspark1 bash
cd /home/work
python3 ./Kafka-Pyspark/producer_v2.py
```

3. run spark streaming job
```bash
spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.mongodb.spark:mongo-spark-connector_2.12:3.0.1 \
    ./Kafka-Pyspark/consumer_v2.py
```

4. check the result
```bash
python3 ./test_mongo.py >temp.txt
```
