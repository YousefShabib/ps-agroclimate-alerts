import heapq
import math
import mmh3
import numpy as np


class CountMinSketch:
    def __init__(self, width: int, depth: int, seed: int = 42):
        if width <= 0 or depth <= 0:
            raise ValueError("width and depth must be positive integers")
        self.width = int(width)
        self.depth = int(depth)
        self.seed = int(seed)
        self.table = np.zeros((self.depth, self.width), dtype=np.int64)
        self._row_seeds = [self.seed + i * 1009 for i in range(self.depth)]

    @staticmethod
    def optimal_params(eps: float, delta: float) -> tuple[int, int]:
        if not (0.0 < eps < 1.0) or not (0.0 < delta < 1.0):
            raise ValueError("eps and delta must be in (0, 1)")
        width = math.ceil(math.e / eps)
        depth = math.ceil(math.log(1.0 / delta))
        return int(width), int(depth)

    @classmethod
    def for_error(cls, eps: float, delta: float, seed: int = 42) -> "CountMinSketch":
        width, depth = cls.optimal_params(eps, delta)
        return cls(width=width, depth=depth, seed=seed)

    def add(self, key: str, count: int = 1) -> None:
        w = self.width
        for row, s in enumerate(self._row_seeds):
            col = mmh3.hash(key, seed=s, signed=False) % w
            self.table[row, col] += count

    def add_many(self, keys: list[str], counts: list[int] | None = None) -> None:
        if counts is None:
            for key in keys:
                self.add(key, 1)
        else:
            if len(keys) != len(counts):
                raise ValueError("keys and counts must have the same length")
            for key, c in zip(keys, counts):
                self.add(key, int(c))

    def estimate(self, key: str) -> int:
        w = self.width
        est = None
        for row, s in enumerate(self._row_seeds):
            col = mmh3.hash(key, seed=s, signed=False) % w
            val = int(self.table[row, col])
            if est is None or val < est:
                est = val
        return est if est is not None else 0

    def merge(self, other: "CountMinSketch") -> None:
        if self.width != other.width or self.depth != other.depth or self.seed != other.seed:
            raise ValueError("Cannot merge CountMinSketch instances with different dimensions or seeds")
        self.table += other.table

    def memory_bytes(self) -> int:
        return int(self.table.nbytes)


class TopK:
    """Heavy hitters tracker backed by a Count-Min Sketch."""

    def __init__(self, k: int, cms: CountMinSketch):
        if k <= 0:
            raise ValueError("k must be positive")
        self.k = int(k)
        self.cms = cms
        self._counts: dict[str, int] = {}

    def update(self, keys: list[str]) -> None:
        for key in keys:
            self.cms.add(key, 1)
            est = self.cms.estimate(key)
            if key in self._counts:
                self._counts[key] = est
            elif len(self._counts) < self.k:
                self._counts[key] = est
            else:
                min_key = min(self._counts, key=self._counts.get)
                if est > self._counts[min_key]:
                    del self._counts[min_key]
                    self._counts[key] = est

    def items(self) -> list[tuple[str, int]]:
        # Refresh estimates from CMS in case external adds occurred, then sort descending
        refreshed = [(k, self.cms.estimate(k)) for k in self._counts]
        return heapq.nlargest(self.k, refreshed, key=lambda x: x[1])