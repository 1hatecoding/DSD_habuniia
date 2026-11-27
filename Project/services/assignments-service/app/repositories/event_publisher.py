import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import aio_pika

from app.core.rabbitmq import RabbitMQClient

logger = logging.getLogger(__name__)


class EventPublisher:
    def __init__(self, rmq_client: RabbitMQClient) -> None:
        self._rmq = rmq_client

    async def publish_assignment_event(
        self,
        event_type: str,
        assignment: dict[str, Any],
    ) -> None:
        routing_key = f"assignment.{event_type.lower()}"
        event_payload = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "assignment_id": assignment["id"],
            "student_id": assignment["student_id"],
            "topic": assignment["topic"],
            "target_score": assignment["target_score"],
            "achieved_score": assignment.get("achieved_score"),
            "status": assignment["status"],
            "occurred_at": datetime.now(timezone.utc).isoformat(),
        }
        body = json.dumps(event_payload, default=str).encode("utf-8")
        message = aio_pika.Message(
            body=body,
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        try:
            await self._rmq.exchange.publish(message, routing_key=routing_key)
            logger.info("Published %s for assignment %s", event_type, assignment["id"])
        except Exception as exc:
            logger.warning("Failed to publish %s to RabbitMQ: %s", event_type, exc)
