import json
import logging
from aiokafka import AIOKafkaConsumer
from app.database import get_database

logger = logging.getLogger(__name__)


class KafkaEventConsumer:
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        self.bootstrap_servers = bootstrap_servers
        self.consumer = None

    async def start(self):
        self.consumer = AIOKafkaConsumer(
            'delivery.completed',
            bootstrap_servers=self.bootstrap_servers,
            group_id="review-service",
            enable_auto_commit=False,
            value_deserializer=lambda v: json.loads(v.decode('utf-8')) if v else None
        )
        await self.consumer.start()
        await self.consume_events()

    async def stop(self):
        if self.consumer:
            await self.consumer.stop()

    async def consume_events(self):
        try:
            async for msg in self.consumer:
                try:
                    if not msg.value:
                        continue

                    event_data = msg.value
                    if event_data.get('event_type') != 'delivery.completed':
                        await self.consumer.commit()
                        continue

                    data = event_data.get('data') or {}
                    await self._mark_review_eligibility(
                        user_id=data.get('user_id'),
                        restaurant_id=data.get('restaurant_id'),
                        order_id=data.get('order_id'),
                    )

                    await self.consumer.commit()
                except Exception as e:
                    logger.error(f"Error processing delivery.completed: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Consumer error: {e}")

    async def _mark_review_eligibility(self, user_id: int, restaurant_id: int, order_id: int):
        if not user_id or not restaurant_id:
            return
        db = get_database()
        # помечаем право оставить отзыв в отдельной коллекции
        await db.review_eligibility.update_one(
            {"user_id": user_id, "restaurant_id": restaurant_id, "order_id": order_id},
            {"$set": {"eligible": True}},
            upsert=True,
        )


event_consumer = KafkaEventConsumer()


