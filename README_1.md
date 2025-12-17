# 容器网络运行方法

1. 将`pysparkd.dockerfile` 和 `kafka-compose.yml` 复制到Twitter目录；
对`producer-validation-tweets.py`和`consumer-pyspark.py`做如下修改：
    1. 把所有 `localhost:9092` 替换为 `kafka1:19092`;
    2. 注释掉 `consumer-pyspark.py` 第85行 `collection.insert_one(tweet_doc)`.现在还不支持MongoDB。确定我们用啥数据库存储之后可以添加。

    运行
    ```
    docker-compose -f kafka-compose.yml up -d --build
    ```
    pyspark1容器内的/home/work目录挂载到当前目录了，容器内外做的修改会同步。


2. 进入容器kafka1并运行
    ```
    docker exec -it kafka1 /bin/bash
    > kafka-topics --create --topic twitter --bootstrap-server localhost:9092
    ```

3. 进入容器pyspark1并运行
    ```
    docker exec -it pyspark1 /bin/bash
    > cd /home/work/Kafka-PySpark
    > python3 ./producer-validation-tweets.py
    另一个终端内：
    > python3 ./consumer-pyspark.py
    ```

4. 运行结果长这样
![k-ps.png](k-ps.png)