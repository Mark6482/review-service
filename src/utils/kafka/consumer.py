import json
import logging
from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError
from src.db.session import get_database
from src.core.config import settings

logger = logging.getLogger(__name__)

class KafkaEventConsumer:
    def __init__(self, bootstrap_servers: str = settings.KAFKA_BOOTSTRAP_SERVERS):
        self.bootstrap_servers = bootstrap_servers
        self.consumer = None

    async def start(self):
        try:
            self.consumer = AIOKafkaConsumer(
                'delivery.completed',
                bootstrap_servers=self.bootstrap_servers,
                group_id="review-service",
                enable_auto_commit=False,
                value_deserializer=lambda v: json.loads(v.decode('utf-8')) if v else None
            )
            await self.consumer.start()
            logger.info("Kafka consumer started")
            await self.consume_events()
        except KafkaError as e:
            logger.error(f"Failed to start Kafka consumer: {e}")

    async def stop(self):
        if self.consumer:
            await self.consumer.stop()
            logger.info("Kafka consumer stopped")

    async def consume_events(self):
        try:
            async for msg in self.consumer:
                try:
                    if not msg.value:
                        logger.warning("Received message with no value")
                        continue

                    event_data = msg.value
                    if event_data.get('event_type') != 'delivery.completed':
                        logger.debug(f"Skipping event of type {event_data.get('event_type')}")
                        await self.consumer.commit()
                        continue

                    data = event_data.get('data') or {}
                    await self._mark_review_eligibility(
                        user_id=data.get('user_id'),
                        restaurant_id=data.get('restaurant_id'),
                        order_id=data.get('order_id'),
                    )

                    await self.consumer.commit()
                    logger.debug("Successfully processed delivery.completed event")
                except Exception as e:
                    logger.error(f"Error processing delivery.completed: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Consumer error: {e}", exc_info=True)

    async def _mark_review_eligibility(self, user_id: int, restaurant_id: int, order_id: int):
        if not user_id or not restaurant_id:
            logger.warning(f"Missing user_id or restaurant_id: user_id={user_id}, restaurant_id={restaurant_id}")
            return
        db = get_database()
        try:
            await db.review_eligibility.update_one(
                {"user_id": user_id, "restaurant_id": restaurant_id, "order_id": order_id},
                {"$set": {"eligible": True}},
                upsert=True,
            )
            logger.info(f"Marked review eligibility for user {user_id}, restaurant {restaurant_id}, order {order_id}")
        except Exception as e:
            logger.error(f"Failed to mark review eligibility: {e}")

event_consumer = KafkaEventConsumer()