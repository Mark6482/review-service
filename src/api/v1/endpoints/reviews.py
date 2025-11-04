from fastapi import APIRouter, HTTPException, status, Query, Header
from typing import List

from src.services.review import review_service
from src.schemas.review import (
    RestaurantReviewCreate, RestaurantReviewResponse, ReviewUpdate,
    CourierReviewCreate, CourierReviewResponse
)

router = APIRouter()

# Restaurant Reviews Endpoints (существующие)
@router.post("/restaurants/{restaurant_id}/reviews", response_model=RestaurantReviewResponse, status_code=status.HTTP_201_CREATED)
async def create_restaurant_review(
    restaurant_id: int,
    review: RestaurantReviewCreate,
    x_user_id: int | None = Header(None, alias="X-User-Id")
):
    """Создать отзыв о ресторане"""
    if x_user_id is not None and review.user_id != x_user_id:
        review = RestaurantReviewCreate(
            rating=review.rating,
            comment=review.comment,
            user_id=x_user_id,
        )
    created = await review_service.create_restaurant_review(restaurant_id, review)
    if not created:
        raise HTTPException(status_code=400, detail="User is not eligible to review this restaurant")
    return created

@router.put("/restaurants/{restaurant_id}/reviews/{review_id}", response_model=RestaurantReviewResponse)
async def update_restaurant_review(
    restaurant_id: int,
    review_id: str,
    review_update: ReviewUpdate
):
    """Обновить отзыв о ресторане"""
    existing_review = await review_service.get_restaurant_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["restaurant_id"] != restaurant_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this restaurant")
    
    updated_review = await review_service.update_restaurant_review(review_id, review_update)
    if not updated_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return updated_review

@router.delete("/restaurants/{restaurant_id}/reviews/{review_id}")
async def delete_restaurant_review(
    restaurant_id: int,
    review_id: str
):
    """Удалить отзыв о ресторане"""
    existing_review = await review_service.get_restaurant_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["restaurant_id"] != restaurant_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this restaurant")
    
    success = await review_service.delete_restaurant_review(review_id)
    if not success:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return {"message": "Review deleted successfully"}

@router.get("/restaurants/{restaurant_id}/reviews", response_model=List[RestaurantReviewResponse])
async def get_restaurant_reviews(
    restaurant_id: int,
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000)
):
    """Получить отзывы о ресторане"""
    return await review_service.get_restaurant_reviews(restaurant_id, skip, limit)

# Courier Reviews Endpoints (расширенные)
@router.post("/couriers/{courier_id}/reviews", response_model=CourierReviewResponse, status_code=status.HTTP_201_CREATED)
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
    return await review_service.create_courier_review(courier_id, review)

@router.put("/couriers/{courier_id}/reviews/{review_id}", response_model=CourierReviewResponse)
async def update_courier_review(
    courier_id: int,
    review_id: str,
    review_update: ReviewUpdate
):
    """Обновить отзыв о курьере"""
    existing_review = await review_service.get_courier_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["courier_id"] != courier_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this courier")
    
    updated_review = await review_service.update_courier_review(review_id, review_update)
    if not updated_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return updated_review

@router.delete("/couriers/{courier_id}/reviews/{review_id}")
async def delete_courier_review(
    courier_id: int,
    review_id: str
):
    """Удалить отзыв о курьере"""
    existing_review = await review_service.get_courier_review(review_id)
    if not existing_review:
        raise HTTPException(status_code=404, detail="Review not found")
    
    if existing_review["courier_id"] != courier_id:
        raise HTTPException(status_code=400, detail="Review does not belong to this courier")
    
    success = await review_service.delete_courier_review(review_id)
    if not success:
        raise HTTPException(status_code=404, detail="Review not found")
    
    return {"message": "Review deleted successfully"}

@router.get("/couriers/{courier_id}/reviews", response_model=List[CourierReviewResponse])
async def get_courier_reviews(
    courier_id: int,
    skip: int = Query(0, ge=0),
    limit: int = Query(100, ge=1, le=1000)
):
    """Получить отзывы о курьере"""
    return await review_service.get_courier_reviews(courier_id, skip, limit)