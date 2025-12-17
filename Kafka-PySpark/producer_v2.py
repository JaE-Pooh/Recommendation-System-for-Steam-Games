import json
import pandas as pd
from kafka import KafkaProducer

# Kafka 配置
KAFKA_BOOTSTRAP_SERVERS = ['kafka1:19092']
TOPIC_GAMES = 'steam_games'
TOPIC_USERS = 'steam_users'
TOPIC_RECOMMENDATIONS = 'steam_recommendations'

# 数据文件路径
DATA_DIR = '/home/work/Data'

def create_producer():
    """创建 Kafka Producer 实例"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda m: json.dumps(m).encode('utf-8'),
            retries=3
        )
        print("Kafka Producer 连接成功")
        return producer
    except Exception as e:
        print(f"Kafka Producer 连接失败: {e}")
        return None

def send_sample_data(producer, limit=100):
    """
    
    # 1. 发送游戏数据
    print(f"发送 {limit} 条游戏数据...")
    try:
        df = pd.read_csv(f'{DATA_DIR}/games.csv', nrows=limit)
        df['date_release'] = df['date_release'].fillna('')
        df['rating'] = df['rating'].fillna('Unknown')
        
        for _, row in df.iterrows():
            producer.send(TOPIC_GAMES, value=row.to_dict())
        producer.flush()
        print(f"✓ 已发送 {len(df)} 条游戏数据")
    except Exception as e:
        print(f"✗ 游戏数据发送失败: {e}")
    
    # 2. 发送用户数据
    print(f"发送 {limit} 条用户数据...")
    try:
        df = pd.read_csv(f'{DATA_DIR}/users.csv', nrows=limit)
        for _, row in df.iterrows():
            producer.send(TOPIC_USERS, value=row.to_dict())
        producer.flush()
        print(f"✓ 已发送 {len(df)} 条用户数据")
    except Exception as e:
        print(f"✗ 用户数据发送失败: {e}")
    """
    # 3. 发送推荐数据
    print(f"发送 {limit} 条推荐数据...")
    try:
        df = pd.read_csv(f'{DATA_DIR}/recommendations.csv', nrows=limit)
        if 'is_recommended' in df.columns:
            df['is_recommended'] = df['is_recommended'].fillna(False).astype(bool)
        
        for _, row in df.iterrows():
            producer.send(TOPIC_RECOMMENDATIONS, value=row.to_dict())
        producer.flush()
        print(f"✓ 已发送 {len(df)} 条推荐数据")
    except Exception as e:
        print(f"✗ 推荐数据发送失败: {e}")

if __name__ == "__main__":
    producer = create_producer()
    if producer:
        send_sample_data(producer, limit=1000000)  # 发送 1000 条测试数据
        producer.close()
        print("\n✓ 测试数据发送完成！")
