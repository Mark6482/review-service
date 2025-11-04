import json
import uuid
import logging
from datetime import datetime
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from src.core.config import settings

logger = logging.getLogger(__name__)

class KafkaEventProducer:
    def __init__(self, bootstrap_servers: str = settings.KAFKA_BOOTSTRAP_SERVERS):
        self.bootstrap_servers = bootstrap_servers
        self.producer = None
        self._running = False

    async def start(self):
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
            )
            await self.producer.start()
            self._running = True
            logger.info("Kafka producer started successfully")
        except Exception as e:
            logger.error(f"Failed to start Kafka producer: {e}")
            self._running = False

    async def stop(self):
        self._running = False
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka producer stopped")

    async def _send_event(self, topic: str, event_type: str, data: dict):
        """Базовый метод для отправки событий"""
        if not self._running or not self.producer:
            logger.warning("Kafka producer is not running, skipping event")
            return False

        event = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "timestamp": datetime.utcnow().isoformat(),
            "source_service": "review-service",
            "data": data
        }
        
        try:
            await self.producer.send_and_wait(topic, event)
            logger.info(f"Event {event_type} sent successfully: {data.get('review_id', 'unknown')}")
            return True
        except KafkaError as e:
            logger.error(f"Kafka error sending event {event_type}: {e}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error sending event {event_type}: {e}")
            return False

    async def send_restaurant_review_created(self, review_data: dict):
        """Отправка события создания отзыва о ресторане"""
        return await self._send_event("restaurant.review_created", "restaurant.review_created", review_data)

    async def send_restaurant_review_updated(self, review_data: dict):
        """Отправка события обновления отзыва о ресторане"""
        return await self._send_event("restaurant.review_updated", "restaurant.review_updated", review_data)

    async def send_restaurant_review_deleted(self, review_data: dict):
        """Отправка события удаления отзыва о ресторане"""
        return await self._send_event("restaurant.review_deleted", "restaurant.review_deleted", review_data)

    async def send_courier_review_created(self, review_data: dict):
        """Отправка события создания отзыва о курьере"""
        return await self._send_event("courier.review_created", "courier.review_created", review_data)

    async def send_courier_review_updated(self, review_data: dict):
        """Отправка события обновления отзыва о курьере"""
        return await self._send_event("courier.review_updated", "courier.review_updated", review_data)

    async def send_courier_review_deleted(self, review_data: dict):
        """Отправка события удаления отзыва о курьере"""
        return await self._send_event("courier.review_deleted", "courier.review_deleted", review_data)

# Глобальный экземпляр продюсера
event_producer = KafkaEventProducer()