from bson import ObjectId
from datetime import datetime
from typing import List, Optional
from src.db.session import get_database
from src.schemas.review import (
    RestaurantReviewCreate, CourierReviewCreate, 
    ReviewUpdate, ReviewType
)
from src.utils.kafka.producer import event_producer

class ReviewService:
    def __init__(self):
        pass

    def _get_db(self):
        return get_database()

    def _transform_review(self, review_data):
        if review_data and '_id' in review_data:
            review_data['id'] = str(review_data['_id'])
            del review_data['_id']
        return review_data

    def _serialize_datetime(self, obj):
        """Сериализация datetime для JSON"""
        if isinstance(obj, datetime):
            return obj.isoformat()
        return obj

    # Restaurant Reviews
    async def create_restaurant_review(self, restaurant_id: int, review: RestaurantReviewCreate):
        db = self._get_db()
        # Валидация права на отзыв
        eligibility = await db.review_eligibility.find_one({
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
        created_review = await db.restaurant_reviews.find_one({"_id": result.inserted_id})
        transformed_review = self._transform_review(created_review)
        
        # ✅ ОТПРАВКА СОБЫТИЯ СОЗДАНИЯ
        if transformed_review:
            await self._send_restaurant_review_created_event(transformed_review)
        
        return transformed_review

    async def update_restaurant_review(self, review_id: str, review_update: ReviewUpdate):
        db = self._get_db()
        
        # Получаем текущий отзыв до обновления
        current_review = await self.get_restaurant_review(review_id)
        if not current_review:
            return None
        
        update_data = {**review_update.dict(exclude_unset=True), "updated_at": datetime.utcnow()}
        
        result = await db.restaurant_reviews.update_one(
            {"_id": ObjectId(review_id)},
            {"$set": update_data}
        )
        
        if result.modified_count:
            # Получаем обновленный отзыв
            updated_review = await self.get_restaurant_review(review_id)
            transformed_review = self._transform_review(updated_review)
            
            # ✅ ОТПРАВКА СОБЫТИЯ ОБНОВЛЕНИЯ
            if transformed_review:
                await self._send_restaurant_review_updated_event(transformed_review, current_review)
            
            return transformed_review
        return None

    async def delete_restaurant_review(self, review_id: str):
        db = self._get_db()
        
        # Получаем отзыв перед удалением для события
        review_to_delete = await self.get_restaurant_review(review_id)
        if not review_to_delete:
            return False
        
        result = await db.restaurant_reviews.delete_one({"_id": ObjectId(review_id)})
        success = result.deleted_count > 0
        
        # ✅ ОТПРАВКА СОБЫТИЯ УДАЛЕНИЯ
        if success:
            await self._send_restaurant_review_deleted_event(review_to_delete)
        
        return success

    # Courier Reviews с событиями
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
        transformed_review = self._transform_review(created_review)
        
        # ✅ ОТПРАВКА СОБЫТИЯ СОЗДАНИЯ ОТЗЫВА О КУРЬЕРЕ
        if transformed_review:
            await self._send_courier_review_created_event(transformed_review)
        
        return transformed_review

    async def update_courier_review(self, review_id: str, review_update: ReviewUpdate):
        """Обновление отзыва о курьере с отправкой события"""
        db = self._get_db()
        
        # Получаем текущий отзыв до обновления
        current_review = await self.get_courier_review(review_id)
        if not current_review:
            return None
        
        update_data = {**review_update.dict(exclude_unset=True), "updated_at": datetime.utcnow()}
        
        result = await db.courier_reviews.update_one(
            {"_id": ObjectId(review_id)},
            {"$set": update_data}
        )
        
        if result.modified_count:
            # Получаем обновленный отзыв
            updated_review = await self.get_courier_review(review_id)
            transformed_review = self._transform_review(updated_review)
            
            # ✅ ОТПРАВКА СОБЫТИЯ ОБНОВЛЕНИЯ
            if transformed_review:
                await self._send_courier_review_updated_event(transformed_review, current_review)
            
            return transformed_review
        return None

    async def delete_courier_review(self, review_id: str):
        """Удаление отзыва о курьере с отправкой события"""
        db = self._get_db()
        
        # Получаем отзыв перед удалением для события
        review_to_delete = await self.get_courier_review(review_id)
        if not review_to_delete:
            return False
        
        result = await db.courier_reviews.delete_one({"_id": ObjectId(review_id)})
        success = result.deleted_count > 0
        
        # ✅ ОТПРАВКА СОБЫТИЯ УДАЛЕНИЯ
        if success:
            await self._send_courier_review_deleted_event(review_to_delete)
        
        return success

    # ✅ МЕТОДЫ ДЛЯ ОТПРАВКИ СОБЫТИЙ RESTAURANT
    async def _send_restaurant_review_created_event(self, review: dict):
        """Отправка события создания отзыва о ресторане"""
        review_data = {
            "review_id": review["id"],
            "restaurant_id": review["restaurant_id"],
            "user_id": review["user_id"],
            "rating": review["rating"],
            "comment": review.get("comment"),
            "created_at": self._serialize_datetime(review["created_at"])
        }
        await event_producer.send_restaurant_review_created(review_data)

    async def _send_restaurant_review_updated_event(self, review: dict, previous_review: dict):
        """Отправка события обновления отзыва о ресторане"""
        review_data = {
            "review_id": review["id"],
            "restaurant_id": review["restaurant_id"],
            "user_id": review["user_id"],
            "previous_rating": previous_review.get("rating"),
            "new_rating": review["rating"],
            "previous_comment": previous_review.get("comment"),
            "new_comment": review.get("comment"),
            "updated_at": self._serialize_datetime(review["updated_at"])
        }
        await event_producer.send_restaurant_review_updated(review_data)

    async def _send_restaurant_review_deleted_event(self, review: dict):
        """Отправка события удаления отзыва о ресторане"""
        review_data = {
            "review_id": review["id"],
            "restaurant_id": review["restaurant_id"],
            "user_id": review["user_id"],
            "rating": review["rating"],
            "deleted_at": self._serialize_datetime(datetime.utcnow())
        }
        await event_producer.send_restaurant_review_deleted(review_data)

    # ✅ МЕТОДЫ ДЛЯ ОТПРАВКИ СОБЫТИЙ COURIER
    async def _send_courier_review_created_event(self, review: dict):
        """Отправка события создания отзыва о курьере"""
        review_data = {
            "review_id": review["id"],
            "courier_id": review["courier_id"],
            "user_id": review["user_id"],
            "order_id": review["order_id"],
            "rating": review["rating"],
            "comment": review.get("comment"),
            "created_at": self._serialize_datetime(review["created_at"])
        }
        await event_producer.send_courier_review_created(review_data)

    async def _send_courier_review_updated_event(self, review: dict, previous_review: dict):
        """Отправка события обновления отзыва о курьере"""
        review_data = {
            "review_id": review["id"],
            "courier_id": review["courier_id"],
            "user_id": review["user_id"],
            "order_id": review["order_id"],
            "previous_rating": previous_review.get("rating"),
            "new_rating": review["rating"],
            "previous_comment": previous_review.get("comment"),
            "new_comment": review.get("comment"),
            "updated_at": self._serialize_datetime(review["updated_at"])
        }
        await event_producer.send_courier_review_updated(review_data)

    async def _send_courier_review_deleted_event(self, review: dict):
        """Отправка события удаления отзыва о курьере"""
        review_data = {
            "review_id": review["id"],
            "courier_id": review["courier_id"],
            "user_id": review["user_id"],
            "order_id": review["order_id"],
            "rating": review["rating"],
            "deleted_at": self._serialize_datetime(datetime.utcnow())
        }
        await event_producer.send_courier_review_deleted(review_data)

    # Базовые методы получения (без изменений)
    async def get_restaurant_reviews(self, restaurant_id: int, skip: int = 0, limit: int = 100):
        db = self._get_db()
        cursor = db.restaurant_reviews.find(
            {"restaurant_id": restaurant_id}
        ).sort("created_at", -1).skip(skip).limit(limit)
        
        reviews = await cursor.to_list(length=limit)
        return [self._transform_review(review) for review in reviews]

    async def get_restaurant_review(self, review_id: str):
        db = self._get_db()
        review = await db.restaurant_reviews.find_one({"_id": ObjectId(review_id)})
        return self._transform_review(review)

    async def get_courier_reviews(self, courier_id: int, skip: int = 0, limit: int = 100):
        db = self._get_db()
        cursor = db.courier_reviews.find(
            {"courier_id": courier_id}
        ).sort("created_at", -1).skip(skip).limit(limit)
        
        reviews = await cursor.to_list(length=limit)
        return [self._transform_review(review) for review in reviews]

    async def get_courier_review(self, review_id: str):
        db = self._get_db()
        review = await db.courier_reviews.find_one({"_id": ObjectId(review_id)})
        return self._transform_review(review)


review_service = ReviewService()