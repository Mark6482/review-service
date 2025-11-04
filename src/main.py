from fastapi import FastAPI
from src.core.config import settings
from src.db.session import connect_to_mongo, close_mongo_connection
from src.utils.kafka.consumer import event_consumer
from src.utils.kafka.producer import event_producer
from src.api.v1.api import api_router

app = FastAPI(
    title=settings.PROJECT_NAME,
    description="Микросервис для управления отзывами и рейтингами ресторанов и курьеров",
    version="1.0.0"
)

app.include_router(api_router, prefix="/api/v1")

@app.on_event("startup")
async def startup_event():
    await connect_to_mongo()
    await event_producer.start()  
    import asyncio
    asyncio.create_task(event_consumer.start())

@app.on_event("shutdown")
async def shutdown_event():
    await close_mongo_connection()
    await event_consumer.stop()
    await event_producer.stop()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8005)