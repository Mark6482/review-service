from fastapi import FastAPI, HTTPException, status, Query, Header
from typing import List

from app.database import connect_to_mongo, close_mongo_connection
from app.kafka.consumer import event_consumer
from app.schemas import (
    RestaurantReviewCreate, RestaurantReviewResponse, ReviewUpdate,
    CourierReviewCreate, CourierReviewResponse
)
from app.crud import review_crud

app = FastAPI(
    title="Сервис Отзывов и Рейтингов",
    description="Микросервис для управления отзывами и рейтингами ресторанов, курьеров и заказов",
    version="1.0.0"
)

@app.on_event("startup")
async def startup_event():
    await connect_to_mongo()
    import asyncio
    asyncio.create_task(event_consumer.start())

@app.on_event("shutdown")
async def shutdown_event():
    await close_mongo_connection()
    await event_consumer.stop()

# Restaurant Reviews Endpoints
@app.post("/restaurants/{restaurant_id}/reviews", response_model=RestaurantReviewResponse, status_code=status.HTTP_201_CREATED)
async def create_restaurant_review(
    restaurant_id: int,
    review: RestaurantReviewCreate,
    x_user_id: int | None = Header(None, alias="X-User-Id")
):
    """Создать отзыв о ресторане"""
    # Принудительно используем user_id из заголовка API Gateway, если он есть
    if x_user_id is not None and review.user_id != x_user_id:
        review = RestaurantReviewCreate(
            rating=review.rating,
            comment=review.comment,
            user_id=x_user_id,
        )
    created = await review_crud.create_restaurant_review(restaurant_id, review)
    if not created:
        raise HTTPException(status_code=400, detail="User is not eligible to review this restaurant")
    return created

@app.put("/restaurants/{restaurant_id}/reviews/{review_id}", response_model=RestaurantReviewResponse)
async def update_restaurant_review(
    restaurant_id: int,
    review_id: str,
    review_update: ReviewUpdate
):
    """Обновить отзыв о ресторане"""
    # Проверяем существование отзыва
    existing_review = await review_crud.get_restaurant_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["restaurant_id"] != restaurant_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this restaurant")
    
    updated_review = await review_crud.update_restaurant_review(review_id, review_update)
    if not updated_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return updated_review

@app.delete("/restaurants/{restaurant_id}/reviews/{review_id}")
async def delete_restaurant_review(
    restaurant_id: int,
    review_id: str
):
    """Удалить отзыв о ресторане"""
    # Проверяем существование отзыва
    existing_review = await review_crud.get_restaurant_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["restaurant_id"] != restaurant_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this restaurant")
    
    success = await review_crud.delete_restaurant_review(review_id)
    if not success:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return {"message": "Review deleted successfully"}

@app.get("/restaurants/{restaurant_id}/reviews", response_model=List[RestaurantReviewResponse])
async def get_restaurant_reviews(
    restaurant_id: int,
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000)
):
    """Получить отзывы о ресторане"""
    return await review_crud.get_restaurant_reviews(restaurant_id, skip, limit)

# Courier Reviews Endpoints
@app.post("/couriers/{courier_id}/reviews", response_model=CourierReviewResponse, status_code=status.HTTP_201_CREATED)
async def create_courier_review(
    courier_id: int,
    review: CourierReviewCreate,
    x_user_id: int | None = Header(None, alias="X-User-Id")
    ):
    """Создать отзыв о курьере"""
    if x_user_id is not None and review.user_id != x_user_id:
        review = CourierReviewCreate(
            rating=review.rating,
            comment=review.comment,
            user_id=x_user_id,
            order_id=review.order_id,
        )
    return await review_crud.create_courier_review(courier_id, review)

@app.get("/couriers/{courier_id}/reviews", response_model=List[CourierReviewResponse])
async def get_courier_reviews(
    courier_id: int,
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000)
):
    """Получить отзывы о курьере"""
    return await review_crud.get_courier_reviews(courier_id, skip, limit)

@app.get("/health")
async def health_check():
    """Проверка здоровья сервиса"""
    return {"status": "healthy", "service": "review-service"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)