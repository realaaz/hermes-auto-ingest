"""Resource guards: pause ingestion before the host suffers."""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass


def mem_available_mb() -> int:
    try:
        with open("/proc/meminfo", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) // 1024
    except OSError:
        pass
    return 999999


def load1() -> float:
    try:
        return os.getloadavg()[0]
    except OSError:
        return 0.0


def disk_free_mb(path: str) -> int:
    try:
        return shutil.disk_usage(path).free // (1024 * 1024)
    except OSError:
        return 999999


@dataclass(frozen=True)
class Limits:
    pause_below_mb: int = 700
    stop_below_mb: int = 400
    max_load1: float = 3.0
    min_disk_mb: int = 2048

    def pause_reason(self, watch_path: str) -> str | None:
        mem = mem_available_mb()
        if mem < self.stop_below_mb:
            return f"memory critical: {mem}MB available"
        if mem < self.pause_below_mb:
            return f"memory low: {mem}MB available"
        if load1() > self.max_load1:
            return f"load high: {load1():.2f}"
        if disk_free_mb(watch_path) < self.min_disk_mb:
            return "disk low"
        return None
