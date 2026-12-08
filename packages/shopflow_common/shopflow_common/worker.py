import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from time import monotonic

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Processor = Callable[[AsyncSession], Awaitable[bool]]
IDLE_SECONDS = 0.25
MAX_PAUSE_SECONDS = 30.0


async def run_processors(
    sessions: async_sessionmaker[AsyncSession],
    processors: Sequence[Processor],
    logger: logging.Logger,
) -> None:
    """Run each processor in turn forever; a processor returns True when it did work.

    A failing processor is paused with exponential backoff, while the others keep
    going: one broken step must not stop, for example, reservation expiry.
    """
    failures = [0] * len(processors)
    paused_until = [0.0] * len(processors)
    while True:
        progressed = False
        for index, process in enumerate(processors):
            if monotonic() < paused_until[index]:
                continue
            try:
                async with sessions() as session:
                    progressed = await process(session) or progressed
                failures[index] = 0
            except (SQLAlchemyError, ValueError, OSError):
                failures[index] += 1
                pause = min(2.0 ** (failures[index] - 1), MAX_PAUSE_SECONDS)
                paused_until[index] = monotonic() + pause
                logger.exception(
                    "Processor %s failed; paused for %.0f s", getattr(process, "__name__", process), pause,
                )
        if not progressed:
            await asyncio.sleep(IDLE_SECONDS)
