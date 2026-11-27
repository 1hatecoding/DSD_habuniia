import json
import logging
from typing import Awaitable, Callable

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection

from app.core.config import settings
from app.core.rabbitmq import create_rabbitmq_connection

logger = logging.getLogger(__name__)


class EventConsumer:
    def __init__(self, message_handler: Callable[[dict], Awaitable[None]]) -> None:
        self._handler = message_handler
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None

    async def start(self) -> None:
        self._connection = await create_rabbitmq_connection()
        self._channel = await self._connection.channel()
        await self._channel.set_qos(prefetch_count=10)

        exchange = await self._channel.declare_exchange(
            settings.rabbitmq_exchange,
            aio_pika.ExchangeType.TOPIC,
            durable=True,
        )
        queue = await self._channel.declare_queue(settings.rabbitmq_queue, durable=True)
        await queue.bind(exchange, routing_key="assignment.*")
        await queue.consume(self._on_message)
        logger.info(
            "Activity consumer listening on queue '%s' (exchange '%s')",
            settings.rabbitmq_queue,
            settings.rabbitmq_exchange,
        )

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        async with message.process():
            payload = json.loads(message.body.decode("utf-8"))
            logger.info(
                "Received event %s for student %s",
                payload.get("event_type"),
                payload.get("student_id"),
            )
            await self._handler(payload)

    async def stop(self) -> None:
        if self._connection is not None and not self._connection.is_closed:
            await self._connection.close()
            self._connection = None
            self._channel = None
