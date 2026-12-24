from __future__ import annotations

import os
import time


def new_run_id(now_ns: int | None = None) -> str:
    if now_ns is None:
        now_ns = time.time_ns()
    ms = now_ns // 1_000_000
    rand = int.from_bytes(os.urandom(10), "big")
    rand_a = (rand >> 62) & 0x0FFF
    rand_b = rand & ((1 << 62) - 1)
    val = (ms & ((1 << 48) - 1)) << 80
    val |= 0x7 << 76
    val |= rand_a << 64
    val |= 0b10 << 62
    val |= rand_b
    return f"{val:032x}"
