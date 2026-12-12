from __future__ import annotations

import asyncio
from dataclasses import dataclass

__all__ = ["SlotClaim"]


@dataclass(frozen=True)
class SlotClaim:
    """Shared by every task that may POST a booking for one (booking, slot).

    `lock` is held while shots are in flight, so the window attempt, its grace
    phase and the poll never fire at the same time. `won` is set when the slot
    is booked (or may be booked) and nobody else must fire.
    """

    won: asyncio.Event
    lock: asyncio.Lock
