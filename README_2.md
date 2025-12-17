# Steam 数据 Kafka Producer 说明文档

## 概述

`producer.py` 是一个 Kafka 生产者脚本,负责读取 Steam 游戏数据集,进行预处理,并将数据以 JSON 格式发送到 Kafka 的不同主题(Topic)中。

## 数据源

脚本处理以下三个 CSV 文件:

1. **games.csv** - 游戏基本信息
2. **users.csv** - 用户统计信息  
3. **recommendations.csv** - 用户评论和推荐数据

## Kafka 主题 (Topics)

数据被发送到三个不同的 Kafka 主题:

| 主题名称 | 数据来源 | 说明 |
|---------|---------|------|
| `steam_games` | games.csv | 游戏的详细信息 |
| `steam_users` | users.csv | 用户的统计数据 |
| `steam_recommendations` | recommendations.csv | 用户对游戏的评论和推荐 |

## 数据格式说明

### 1. steam_games (游戏数据)

**原始 CSV 字段:**
```
app_id, title, date_release, win, mac, linux, rating, positive_ratio, 
user_reviews, price_final, price_original, discount, steam_deck
```

**数据预处理:**
- 填充缺失值:
  - `date_release` 空值填充为空字符串 `""`
  - `rating` 空值填充为 `"Unknown"`
- 布尔值转换: `win`, `mac`, `linux`, `steam_deck` 转换为布尔类型

**发送到 Kafka 的 JSON 格式示例:**
```json
{
  "app_id": 13500,
  "title": "Prince of Persia: Warrior Within™",
  "date_release": "2008-11-21",
  "win": true,
  "mac": false,
  "linux": false,
  "rating": "Very Positive",
  "positive_ratio": 84,
  "user_reviews": 2199,
  "price_final": 9.99,
  "price_original": 9.99,
  "discount": 0.0,
  "steam_deck": true
}
```

**发送策略:**
- 每 1000 条数据刷新一次缓冲区
- 发送完成后打印总数

### 2. steam_users (用户数据)

**原始 CSV 字段:**
```
user_id, products, reviews
```

**数据预处理:**
- 无特殊预处理,直接读取发送

**发送到 Kafka 的 JSON 格式示例:**
```json
{
  "user_id": "7360263",
  "products": 359,
  "reviews": 0
}
```

**发送策略:**
- 每 10000 条数据刷新一次缓冲区
- 发送完成后打印总数

### 3. steam_recommendations (推荐数据)

**原始 CSV 字段:**
```
app_id, helpful, funny, date, is_recommended, hours, user_id, review_id
```

**数据预处理:**
- 布尔值转换: `is_recommended` 转换为布尔类型
- 使用分块读取 (chunksize=10000) 以处理大文件

**发送到 Kafka 的 JSON 格式示例:**
```json
{
  "app_id": 259432,
  "helpful": 3,
  "funny": 2,
  "date": "2023-05-15",
  "is_recommended": true,
  "hours": 125.5,
  "user_id": "76561198012345678",
  "review_id": "123456789"
}
```

**发送策略:**
- 分块读取,每块 10000 条记录
- 每处理完一块就刷新缓冲区并打印进度
- 适合处理大型数据集 (recommendations.csv 约 2GB)

## 数据处理流程

```
┌─────────────────┐
│  读取 CSV 文件   │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   数据预处理     │
│ - 填充缺失值     │
│ - 类型转换       │
│ - 数据清洗       │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ 转换为 JSON 格式 │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│ 发送到 Kafka     │
│ (指定 Topic)     │
└────────┬────────┘
         │
         ▼
┌─────────────────┐
│   刷新缓冲区     │
└─────────────────┘
```

## 核心代码逻辑

### 1. 创建 Kafka Producer

```python
producer = KafkaProducer(
    bootstrap_servers=['kafka1:19092', 'localhost:9092'],
    value_serializer=lambda m: json.dumps(m).encode('utf-8'),
    retries=3
)
```

- **bootstrap_servers**: 支持 Docker 内部和本地连接
- **value_serializer**: 自动将 Python 字典序列化为 JSON 字符串并编码为 UTF-8
- **retries**: 发送失败时重试 3 次

### 2. 数据发送

```python
for _, row in df.iterrows():
    data = row.to_dict()  # 将 Pandas Series 转换为字典
    producer.send(TOPIC_NAME, value=data)  # 发送到指定主题
```

### 3. 缓冲区管理

```python
producer.flush()  # 强制发送缓冲区中的所有消息
```

## 运行方式

### 在 Docker 容器内运行 (推荐)

```bash
docker exec -it pyspark1 bash
cd /home/work
python3 producer.py
```

### 在本地运行

```bash
# 先安装依赖
pip install pandas kafka-python

# 运行脚本
python producer.py
```

## 输出示例

```
Kafka Producer 连接成功
开始处理 Data/games.csv...
已发送 1000 条游戏数据
已发送 2000 条游戏数据
...
完成：共发送 50000 条游戏数据到主题 'steam_games'

开始处理 Data/users.csv...
已发送 10000 条用户数据
已发送 20000 条用户数据
...
完成：共发送 100000 条用户数据到主题 'steam_users'

开始处理 Data/recommendations.csv...
已发送 10000 条推荐数据
已发送 20000 条推荐数据
...
完成：共发送 5000000 条推荐数据到主题 'steam_recommendations'

所有数据发送完毕，Producer 已关闭。
```

## 验证数据

### 查看 Kafka Topic 列表

```bash
docker exec -it kafka1 kafka-topics --list --bootstrap-server kafka1:19092
```

### 消费数据查看

```bash
# 查看游戏数据 (前 5 条)
docker exec -it kafka1 kafka-console-consumer --bootstrap-server kafka1:19092 --topic steam_games --from-beginning --max-messages 5

# 查看用户数据 (前 5 条)
docker exec -it kafka1 kafka-console-consumer --bootstrap-server kafka1:19092 --topic steam_users --from-beginning --max-messages 5

# 查看推荐数据 (前 5 条)
docker exec -it kafka1 kafka-console-consumer --bootstrap-server kafka1:19092 --topic steam_recommendations --from-beginning --max-messages 5
```

## 注意事项

1. **数据量**: `recommendations.csv` 文件约 2GB,处理时间较长,请耐心等待
2. **内存使用**: 使用分块读取避免内存溢出
3. **网络连接**: 确保 Kafka 服务正在运行且可访问
4. **数据编码**: 所有数据以 UTF-8 编码的 JSON 格式发送
5. **错误处理**: 如果连接失败,会打印错误信息但不会中断程序

## 下一步

数据发送到 Kafka 后,可以:
1. 使用 PySpark 消费数据进行实时处理
2. 进行数据分析和特征工程
3. 构建推荐算法模型
4. 实现实时推荐系统

## 团队分工建议 (3人小组)

为了高效推进项目，建议将后续工作分为 **实时计算**、**离线模型** 和 **服务接口** 三个模块。这种分工方式涵盖了大数据处理的完整链路：采集 -> 计算 -> 挖掘 -> 服务。

### 成员 A: 实时计算与数据存储 (Spark Streaming)
**核心职责**: 负责数据的实时接入与清洗，为推荐算法提供“燃料”。
- **消费 Kafka 数据**: 编写 Spark Streaming 程序消费 `steam_users` 和 `steam_recommendations`。
- **实时统计**: 实现简单的实时指标，如“当前最热游戏榜单”（基于最近 1 小时的评论数）。
- **数据落库**: 将清洗后的数据写入数据库 (如 MongoDB 或 HDFS/Parquet)，供成员 B 训练模型使用。
- **交付物**: `stream_consumer.py` (Spark Streaming 脚本)。

### 成员 B: 推荐算法设计与模型训练 (Spark MLlib)
**核心职责**: 负责推荐系统的“大脑”，设计并训练推荐模型。
- **特征工程**: 从成员 A 存储的数据库中读取历史数据，构建特征向量。
- **模型训练**: 使用 Spark MLlib 实现 **ALS (协同过滤)** 算法，训练 User-Item 推荐模型。
- **模型评估**: 评估模型准确度 (RMSE 等指标)。
- **离线预测**: 为所有用户生成 Top-N 推荐列表，并保存到数据库 (如 Redis 或 MongoDB)。
- **交付物**: `train_model.py` (模型训练脚本)。

### 成员 C: 推荐服务接口与混合策略 (Backend API)
**核心职责**: 负责推荐系统的“大门”，将算法结果暴露给外部。
- **API 开发**: 使用 Flask/Django/FastAPI 开发 HTTP 接口，例如 `GET /recommend/{user_id}`。
- **基于内容的推荐**: 利用 `steam_games` 中的标签/流派信息，实现一个简单的“相似游戏推荐”作为冷启动补充。
- **混合逻辑**: 优先返回成员 B 的 ALS 推荐结果；如果用户是新的（无历史数据），返回成员 A 的“热门榜单”或基于内容的推荐。
- **交付物**: `server.py` (Web 服务脚本)。

### 集成测试方案
1. **启动顺序**: Zookeeper/Kafka -> Producer (模拟数据) -> Member A (Streaming) -> Member B (Training) -> Member C (API)。
2. **测试流程**:
    - **Step 1**: Producer 发送数据，验证 Member A 的 Streaming 程序是否有控制台输出且数据库有数据写入。
    - **Step 2**: 运行 Member B 的训练脚本，验证是否生成了模型文件或推荐结果表。
    - **Step 3**: 启动 Member C 的 API 服务，使用浏览器或 Postman 访问接口，验证能否返回 JSON 格式的推荐列表。
