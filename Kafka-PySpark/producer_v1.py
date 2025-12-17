import json
import time
import pandas as pd
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Kafka 配置
KAFKA_BOOTSTRAP_SERVERS = ['kafka1:19092', 'localhost:9092']
TOPIC_GAMES = 'steam_games'
TOPIC_USERS = 'steam_users'
TOPIC_RECOMMENDATIONS = 'steam_recommendations'

# 数据文件路径
DATA_DIR = 'Data'
GAMES_FILE = f'{DATA_DIR}/games.csv'
USERS_FILE = f'{DATA_DIR}/users.csv'
RECOMMENDATIONS_FILE = f'{DATA_DIR}/recommendations.csv'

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

def process_games(producer):
    """处理并发送游戏数据"""
    print(f"开始处理 {GAMES_FILE}...")
    try:
        # 读取 CSV
        df = pd.read_csv(GAMES_FILE)
        
        # 预处理
        # 填充缺失值
        df['date_release'] = df['date_release'].fillna('')
        df['rating'] = df['rating'].fillna('Unknown')
        
        # 转换布尔值 (Pandas 读取时通常已经是 bool 或 object，确保一致性)
        bool_cols = ['win', 'mac', 'linux', 'steam_deck']
        for col in bool_cols:
            if col in df.columns:
                df[col] = df[col].astype(bool)

        count = 0
        for _, row in df.iterrows():
            data = row.to_dict()
            producer.send(TOPIC_GAMES, value=data)
            count += 1
            if count % 1000 == 0:
                print(f"已发送 {count} 条游戏数据")
                producer.flush() # 定期刷新
        
        producer.flush()
        print(f"完成：共发送 {count} 条游戏数据到主题 '{TOPIC_GAMES}'")

    except Exception as e:
        print(f"处理游戏数据时出错: {e}")

def process_users(producer):
    """处理并发送用户数据"""
    print(f"开始处理 {USERS_FILE}...")
    try:
        df = pd.read_csv(USERS_FILE)
        
        count = 0
        for _, row in df.iterrows():
            data = row.to_dict()
            producer.send(TOPIC_USERS, value=data)
            count += 1
            if count % 10000 == 0:
                print(f"已发送 {count} 条用户数据")
                producer.flush()
        
        producer.flush()
        print(f"完成：共发送 {count} 条用户数据到主题 '{TOPIC_USERS}'")

    except Exception as e:
        print(f"处理用户数据时出错: {e}")

def process_recommendations(producer):
    """处理并发送推荐数据"""
    print(f"开始处理 {RECOMMENDATIONS_FILE}...")
    try:
        # 由于推荐数据量可能很大，使用 chunksize 分块读取
        chunk_size = 10000
        count = 0
        
        for chunk in pd.read_csv(RECOMMENDATIONS_FILE, chunksize=chunk_size):
            # 预处理
            if 'is_recommended' in chunk.columns:
                chunk['is_recommended'] = chunk['is_recommended'].astype(bool)
            
            for _, row in chunk.iterrows():
                data = row.to_dict()
                producer.send(TOPIC_RECOMMENDATIONS, value=data)
                count += 1
            
            print(f"已发送 {count} 条推荐数据")
            producer.flush()
            
            # 为了演示目的，可以在这里加一点延时，模拟流式数据
            # time.sleep(0.1) 

        print(f"完成：共发送 {count} 条推荐数据到主题 '{TOPIC_RECOMMENDATIONS}'")

    except Exception as e:
        print(f"处理推荐数据时出错: {e}")

def main():
    producer = create_producer()
    if not producer:
        return

    # 按顺序处理，或者根据需求并行处理
    # 这里按顺序处理
    process_games(producer)
    process_users(producer)
    process_recommendations(producer)

    producer.close()
    print("所有数据发送完毕，Producer 已关闭。")

if __name__ == "__main__":
    main()
