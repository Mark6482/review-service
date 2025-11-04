from fastapi import APIRouter
from src.api.v1.endpoints import reviews, health

api_router = APIRouter()

api_router.include_router(reviews.router, prefix="/reviews", tags=["reviews"])
api_router.include_router(health.router, prefix="/health", tags=["health"])