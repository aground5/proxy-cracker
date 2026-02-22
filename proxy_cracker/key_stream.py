"""6-char alphanumeric unique key stream."""

from __future__ import annotations

import math
import secrets
import threading
from dataclasses import dataclass

ALPHABET = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
BASE = len(ALPHABET)
KEY_LENGTH = 6
MODULUS = BASE**KEY_LENGTH


def _encode_base62(value: int, width: int = KEY_LENGTH) -> str:
    if value < 0:
        raise ValueError("value must be non-negative")
    chars = []
    n = value
    for _ in range(width):
        n, rem = divmod(n, BASE)
        chars.append(ALPHABET[rem])
    return "".join(reversed(chars))


def _random_coprime_step() -> int:
    while True:
        step = secrets.randbelow(MODULUS - 1) + 1
        if math.gcd(step, MODULUS) == 1:
            return step


@dataclass(frozen=True)
class StreamState:
    start: int
    step: int
    emitted: int


class UniqueKeyStream:
    """Produces a non-repeating permutation stream over 62^6 keys."""

    def __init__(self, start: int | None = None, step: int | None = None) -> None:
        self._start = secrets.randbelow(MODULUS) if start is None else start
        if not (0 <= self._start < MODULUS):
            raise ValueError("start must be in range [0, 62^6)")

        self._step = _random_coprime_step() if step is None else step
        if not (1 <= self._step < MODULUS):
            raise ValueError("step must be in range [1, 62^6)")
        if math.gcd(self._step, MODULUS) != 1:
            raise ValueError("step must be coprime with 62^6")

        self._value = self._start
        self._emitted = 0
        self._lock = threading.Lock()

    def next_key(self) -> str:
        with self._lock:
            value = self._value
            self._value = (self._value + self._step) % MODULUS
            self._emitted += 1
        return _encode_base62(value, KEY_LENGTH)

    def state(self) -> StreamState:
        with self._lock:
            return StreamState(start=self._start, step=self._step, emitted=self._emitted)
