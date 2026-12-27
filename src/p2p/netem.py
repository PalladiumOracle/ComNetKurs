from __future__ import annotations
import asyncio
import logging
import random
import time
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class NetEmProfile:
    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    loss_pct: float = 0.0
    reorder_pct: float = 0.0
    seed: int | None = None

    def describe(self) -> str:
        return (
            f"delay={self.delay_ms:g}ms jitter=+/-{self.jitter_ms:g}ms "
            f"loss={self.loss_pct:g}%"
        )


@dataclass
class NetEmStats:
    applied: int = 0
    dropped: int = 0
    delay_total_ms: float = 0.0

    def to_dict(self) -> dict:
        return {
            "applied": self.applied,
            "dropped": self.dropped,
            "delay_total_ms": round(self.delay_total_ms, 2),
            "avg_delay_ms": round(
                self.delay_total_ms / self.applied, 2
            ) if self.applied else 0.0,
        }


class NetEm:
    def __init__(self, profile: NetEmProfile) -> None:
        self.profile = profile
        self.stats = NetEmStats()
        self._rng = random.Random(profile.seed)

    async def before_send(self) -> bool:
        p = self.profile
        self.stats.applied += 1

        if p.loss_pct > 0 and self._rng.random() * 100.0 < p.loss_pct:
            self.stats.dropped += 1
            logger.debug(
                "netem: пакет потерян (loss=%.1f%%)", p.loss_pct
            )
            return True

        delay = p.delay_ms
        if p.jitter_ms > 0:
            delay += self._rng.uniform(-p.jitter_ms, p.jitter_ms)
        delay = max(0.0, delay)
        if delay > 0:
            self.stats.delay_total_ms += delay
            await asyncio.sleep(delay / 1000.0)
        return False

    def reset(self) -> None:
        self.stats = NetEmStats()
