import pymongo
import pandas as pd

# 定义根据app_id从games.csv查找游戏信息的函数
def get_game_info(app_id, csv_path='/home/work/Data/games.csv'):
    try:
        # 读取CSV文件
        df = pd.read_csv(csv_path)
        
        # 根据app_id过滤数据
        game_row = df[df['app_id'] == app_id]
        
        # 如果找到匹配的游戏
        if not game_row.empty:
            # 将DataFrame行转换为字典并返回
            return game_row.iloc[0].to_dict()
        else:
            return None
    except Exception as e:
        print(f"查找游戏信息时出错: {e}")
        return None

# 示例用法
if __name__ == "__main__":
    print("Popular Games:")
    lst = list(pymongo.MongoClient("mongodb://mongo1:27017/")["steam_rec"]["popular_games"].find().limit(5))
    for item in lst:     
        # 使用新函数查找游戏信息
        app_id = item.get('app_id')
        if app_id:
            game_info = get_game_info(app_id)
            if game_info:
                print(f"游戏详情: {game_info['title']} (发行日期: {game_info['date_release']}) 评价数: {item.get('review_count')}")
            else:
                print(f"未找到app_id为{app_id}的游戏信息")
    
    print()
    print("Active Users:")
    lst = list(pymongo.MongoClient("mongodb://mongo1:27017/")["steam_rec"]["active_users"].find().limit(5))
    for item in lst:
        print(item)

    print()
    print("Average Hours:")
    lst = list(pymongo.MongoClient("mongodb://mongo1:27017/")["steam_rec"]["average_hours"].find().limit(5))   
    for item in lst:       
        # 使用新函数查找游戏信息
        app_id = item.get('app_id')
        if app_id:
            game_info = get_game_info(app_id)
            if game_info:
                print(f"游戏详情: {game_info['title']} (发行日期: {game_info['date_release']}) 平均游玩时长: {item.get('avg_hours'):.2f} 小时")
            else:
                print(f"未找到app_id为{app_id}的游戏信息")
    
    print()
    print("Recommendation Rate:")
    lst = list(pymongo.MongoClient("mongodb://mongo1:27017/")["steam_rec"]["recommendation_rate"].find().limit(5))   
    for item in lst:
        
        # 使用新函数查找游戏信息
        app_id = item.get('app_id')
        if app_id:
            game_info = get_game_info(app_id)
            if game_info:
                print(f"游戏详情: {game_info['title']} (发行日期: {game_info['date_release']}) 推荐率: {item.get('recommendation_rate'):.2%}")
            else:
                print(f"未找到app_id为{app_id}的游戏信息")


