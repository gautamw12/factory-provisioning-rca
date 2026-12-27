import asyncio
import signal
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

from provisioning.settings import settings


def make_producer(client_id: str) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap,
        client_id=client_id,
        acks="all",
        enable_idempotence=True,
        linger_ms=5,
    )


def make_consumer(*topic_names: str, group_id: str | None, **kwargs) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        *topic_names,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        **kwargs,
    )


async def start_client(client: AIOKafkaConsumer | AIOKafkaProducer, attempts: int = 30) -> None:
    for attempt in range(1, attempts + 1):
        try:
            await client.start()
            return
        except KafkaConnectionError:
            if attempt == attempts:
                raise
            await asyncio.sleep(2)


def encode_headers(values: dict[str, object]) -> list[tuple[str, bytes]]:
    return [(k, str(v).encode()) for k, v in values.items() if v is not None]


def decode_headers(headers) -> dict[str, str]:
    return {k: v.decode() for k, v in headers or []}


def run_service(main: Callable[[], Awaitable[None]]) -> None:
    async def runner() -> None:
        task = asyncio.create_task(main())
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, task.cancel)
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(runner())
