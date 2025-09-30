from motor.motor_asyncio import AsyncIOMotorClient
from pymongo import ASCENDING
import os
from dotenv import load_dotenv

load_dotenv()

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
DATABASE_NAME = os.getenv("DATABASE_NAME", "review_service")

class MongoDB:
    client: AsyncIOMotorClient = None
    database = None

db = MongoDB()

async def connect_to_mongo():
    db.client = AsyncIOMotorClient(MONGO_URL)
    db.database = db.client[DATABASE_NAME]
    
    # Создаем индексы для оптимизации запросов
    await db.database.restaurant_reviews.create_index([("restaurant_id", ASCENDING), ("created_at", ASCENDING)])
    await db.database.restaurant_reviews.create_index([("restaurant_id", ASCENDING), ("rating", ASCENDING)])
    await db.database.order_reviews.create_index([("order_id", ASCENDING)])
    await db.database.courier_reviews.create_index([("courier_id", ASCENDING), ("created_at", ASCENDING)])
    print("Connected to MongoDB")

async def close_mongo_connection():
    if db.client:
        db.client.close()

def get_database():
    return db.database