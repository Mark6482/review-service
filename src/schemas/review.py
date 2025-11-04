from pydantic import BaseModel, Field, validator
from typing import Optional, List
from datetime import datetime
from enum import Enum

class ReviewType(str, Enum):
    RESTAURANT = "restaurant"
    COURIER = "courier"
    ORDER = "order"

class ReviewBase(BaseModel):
    rating: int = Field(..., ge=1, le=5, description="Rating from 1 to 5 stars")
    comment: Optional[str] = Field(None, max_length=1000)

class RestaurantReviewCreate(ReviewBase):
    user_id: int

class CourierReviewCreate(ReviewBase):
    user_id: int
    order_id: int

class ReviewResponse(ReviewBase):
    id: str
    type: ReviewType
    user_id: int
    created_at: datetime
    updated_at: Optional[datetime]

class RestaurantReviewResponse(ReviewResponse):
    restaurant_id: int

class CourierReviewResponse(ReviewResponse):
    courier_id: int
    order_id: int

class ReviewUpdate(BaseModel):
    rating: Optional[int] = Field(None, ge=1, le=5)
    comment: Optional[str] = Field(None, max_length=1000)

class RatingStats(BaseModel):
    average_rating: float
    total_reviews: int
    rating_distribution: dict