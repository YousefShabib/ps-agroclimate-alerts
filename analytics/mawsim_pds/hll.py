import math


def hll_precision_for_rsd(rsd: float) -> int:
    """Spark HLL++ precision p for a target relative standard deviation."""
    if rsd <= 0.0:
        raise ValueError("rsd must be positive")
    return int(math.ceil(2.0 * math.log2(1.106 / rsd)))


def hll_memory_bytes(rsd: float) -> int:
    """Estimated Spark HLL++ register memory in bytes (2^p registers at 6 bits each)."""
    p = hll_precision_for_rsd(rsd)
    registers = 1 << p
    return math.ceil((registers * 6) / 8)