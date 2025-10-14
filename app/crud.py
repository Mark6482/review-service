from bson import ObjectId
from datetime import datetime, timedelta
from typing import List, Optional
from app.database import get_database
from app.schemas import (
    RestaurantReviewCreate, CourierReviewCreate, 
    ReviewUpdate, ReviewType
)
from app.database import get_database

class ReviewCRUD:
    def __init__(self):
        pass

    def _get_db(self):
        return get_database()

    def _transform_review(self, review_data):
        if review_data and '_id' in review_data:
            review_data['id'] = str(review_data['_id'])
            del review_data['_id']
        return review_data

    # Restaurant Reviews
    async def create_restaurant_review(self, restaurant_id: int, review: RestaurantReviewCreate):
        db = self._get_db()
        # Валидация права на отзыв: пользователь должен иметь eligibility после доставки
        eligibility = await get_database().review_eligibility.find_one({
            "user_id": review.user_id,
            "restaurant_id": restaurant_id,
            "eligible": True
        })
        if not eligibility:
            return None
        review_data = {
            "type": ReviewType.RESTAURANT,
            "restaurant_id": restaurant_id,
            "rating": review.rating,
            "comment": review.comment,
            "user_id": review.user_id,
            "created_at": datetime.utcnow(),
            "updated_at": datetime.utcnow()
        }
        
        result = await db.restaurant_reviews.insert_one(review_data)
        # Получаем созданный документ и преобразуем _id в id
        created_review = await db.restaurant_reviews.find_one({"_id": result.inserted_id})
        return self._transform_review(created_review)

    async def get_restaurant_reviews(self, restaurant_id: int, skip: int = 0, limit: int = 100):
        db = self._get_db()
        cursor = db.restaurant_reviews.find(
            {"restaurant_id": restaurant_id}
        ).sort("created_at", -1).skip(skip).limit(limit)
        
        reviews = await cursor.to_list(length=limit)
        # Преобразуем все отзывы
        return [self._transform_review(review) for review in reviews]

    async def get_restaurant_review(self, review_id: str):
        db = self._get_db()
        review = await db.restaurant_reviews.find_one({"_id": ObjectId(review_id)})
        return self._transform_review(review)

    async def update_restaurant_review(self, review_id: str, review_update: ReviewUpdate):
        db = self._get_db()
        update_data = {**review_update.dict(exclude_unset=True), "updated_at": datetime.utcnow()}
        
        result = await db.restaurant_reviews.update_one(
            {"_id": ObjectId(review_id)},
            {"$set": update_data}
        )
        
        if result.modified_count:
            review = await self.get_restaurant_review(review_id)
            return self._transform_review(review)
        return None

    async def delete_restaurant_review(self, review_id: str):
        db = self._get_db()
        result = await db.restaurant_reviews.delete_one({"_id": ObjectId(review_id)})
        return result.deleted_count > 0

    # Courier Reviews
    async def create_courier_review(self, courier_id: int, review: CourierReviewCreate):
        db = self._get_db()
        review_data = {
            "type": ReviewType.COURIER,
            "courier_id": courier_id,
            "order_id": review.order_id,
            "rating": review.rating,
            "comment": review.comment,
            "user_id": review.user_id,
            "created_at": datetime.utcnow(),
            "updated_at": datetime.utcnow()
        }
        
        result = await db.courier_reviews.insert_one(review_data)
        created_review = await db.courier_reviews.find_one({"_id": result.inserted_id})
        return self._transform_review(created_review)

    async def get_courier_reviews(self, courier_id: int, skip: int = 0, limit: int = 100):
        db = self._get_db()
        cursor = db.courier_reviews.find(
            {"courier_id": courier_id}
        ).sort("created_at", -1).skip(skip).limit(limit)
        
        reviews = await cursor.to_list(length=limit)
        return [self._transform_review(review) for review in reviews]


review_crud = ReviewCRUD()