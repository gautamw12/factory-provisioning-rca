import asyncio
import json
import sys
from datetime import UTC, datetime

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from provisioning import topics
from provisioning.settings import settings

LEVELS = {"debug": 10, "info": 20, "warning": 30, "error": 40}


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class EventLogger:
    def __init__(self, service: str, level: str | None = None):
        self.service = service
        self.threshold = LEVELS.get(level or settings.log_level, 20)
        self.queue: asyncio.Queue[bytes] | None = None
        self.dropped = 0

    def _emit(self, level: str, event: str, fields: dict) -> None:
        if LEVELS[level] < self.threshold:
            return
        record = {"ts": utc_now(), "level": level, "service": self.service, "event": event}
        record.update({k: v for k, v in fields.items() if v is not None})
        line = json.dumps(record, separators=(",", ":"), default=str)
        sys.stdout.write(line + "\n")
        sys.stdout.flush()
        if self.queue is not None:
            try:
                self.queue.put_nowait(line.encode())
            except asyncio.QueueFull:
                self.dropped += 1

    def debug(self, event: str, **fields) -> None:
        self._emit("debug", event, fields)

    def info(self, event: str, **fields) -> None:
        self._emit("info", event, fields)

    def warning(self, event: str, **fields) -> None:
        self._emit("warning", event, fields)

    def error(self, event: str, **fields) -> None:
        self._emit("error", event, fields)


class LogShipper:
    def __init__(self, producer: AIOKafkaProducer, logger: EventLogger, maxsize: int = 20000):
        self.producer = producer
        self.queue: asyncio.Queue[bytes] = asyncio.Queue(maxsize=maxsize)
        self._task: asyncio.Task | None = None
        logger.queue = self.queue

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        while True:
            line = await self.queue.get()
            try:
                await self.producer.send(topics.PLATFORM_LOGS, line)
            except KafkaError:
                await asyncio.sleep(1)

    async def stop(self) -> None:
        if self._task is None:
            return
        deadline = asyncio.get_running_loop().time() + 3
        while not self.queue.empty() and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.05)
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
