"""Failure policy for throttling and quarantine decisions."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ProxyPolicy:
    base_cooldown_sec: float = 1.0
    max_cooldown_sec: float = 120.0
    isolate_after_consecutive_failures: int = 5
    failure_rate_window: int = 20
    failure_rate_threshold: float = 0.6
    failure_rate_min_samples: int = 10

    def cooldown_after_failure(self, consecutive_failures: int) -> float:
        if consecutive_failures <= 0:
            return 0.0
        delay = self.base_cooldown_sec * (2 ** (consecutive_failures - 1))
        return min(delay, self.max_cooldown_sec)

    def should_isolate(
        self,
        consecutive_failures: int,
        recent_failures: int,
        recent_total: int,
    ) -> bool:
        if consecutive_failures >= self.isolate_after_consecutive_failures:
            return True
        if recent_total < self.failure_rate_min_samples:
            return False
        return (recent_failures / recent_total) >= self.failure_rate_threshold
