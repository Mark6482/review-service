from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING
from src.core.config import settings

class MongoDB:
    client: AsyncIOMotorClient = None
    database = None

db = MongoDB()

async def connect_to_mongo():
    db.client = AsyncIOMotorClient(settings.MONGO_URL)
    db.database = db.client[settings.DATABASE_NAME]
    
    # Создаем индексы для оптимизации запросов
    await db.database.restaurant_reviews.create_index([("restaurant_id", ASCENDING), ("created_at", ASCENDING)])
    await db.database.restaurant_reviews.create_index([("restaurant_id", ASCENDING), ("rating", ASCENDING)])
    await db.database.courier_reviews.create_index([("courier_id", ASCENDING), ("created_at", ASCENDING)])
    print("Connected to MongoDB")

async def close_mongo_connection():
    if db.client:
        db.client.close()

def get_database():
    return db.database