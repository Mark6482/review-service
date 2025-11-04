from fastapi import APIRouter

router = APIRouter()

@router.get("")
async def health_check():
    """Проверка здоровья сервиса"""
    return {"status": "healthy", "service": "review-service"}