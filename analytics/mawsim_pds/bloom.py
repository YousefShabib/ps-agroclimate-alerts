import math
import struct
from pathlib import Path
import mmh3


class BloomFilter:
    def __init__(self, m_bits: int, k: int, seed: int = 42, bit_array: bytearray | None = None):
        if m_bits <= 0 or k <= 0:
            raise ValueError("m_bits and k must be positive integers")
        self.m_bits = int(m_bits)
        self.k = int(k)
        self.seed = int(seed)
        num_bytes = (self.m_bits + 7) // 8
        if bit_array is not None:
            if len(bit_array) != num_bytes:
                raise ValueError(f"Expected {num_bytes} bytes, got {len(bit_array)}")
            self._bits = bit_array
        else:
            self._bits = bytearray(num_bytes)

    @staticmethod
    def optimal_params(n: int, p: float) -> tuple[int, int]:
        if n <= 0 or not (0.0 < p < 1.0):
            raise ValueError("n must be > 0 and p must be in (0, 1)")
        ln2 = math.log(2.0)
        m = math.ceil(-(n * math.log(p)) / (ln2 * ln2))
        k = max(1, round((m / n) * ln2))
        return int(m), int(k)

    @classmethod
    def for_capacity(cls, n: int, p: float, seed: int = 42) -> "BloomFilter":
        m_bits, k = cls.optimal_params(n, p)
        return cls(m_bits=m_bits, k=k, seed=seed)

    def _positions(self, key: str):
        # Kirsch-Mitzenmacher double hashing using 128-bit MurmurHash3
        h1, h2 = mmh3.hash64(key, seed=self.seed, signed=False)
        m = self.m_bits
        for i in range(self.k):
            yield (h1 + i * h2) % m

    def add(self, key: str) -> None:
        bits = self._bits
        for pos in self._positions(key):
            bits[pos >> 3] |= 1 << (pos & 7)

    def __contains__(self, key: str) -> bool:
        bits = self._bits
        for pos in self._positions(key):
            if not (bits[pos >> 3] & (1 << (pos & 7))):
                return False
        return True

    def check_and_add_many(self, keys: list[str]) -> list[bool]:
        """Returns list of booleans: True if seen before (drop); unseen keys are added."""
        results: list[bool] = []
        bits = self._bits
        m = self.m_bits
        k = self.k
        seed = self.seed

        for key in keys:
            h1, h2 = mmh3.hash64(key, seed=seed, signed=False)
            seen = True
            for i in range(k):
                pos = (h1 + i * h2) % m
                byte_idx = pos >> 3
                mask = 1 << (pos & 7)
                if not (bits[byte_idx] & mask):
                    seen = False
                    bits[byte_idx] |= mask
            results.append(seen)
        return results

    def memory_bytes(self) -> int:
        return len(self._bits)

    def save(self, path: str) -> None:
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        header = struct.pack("<QII", self.m_bits, self.k, self.seed)
        with p.open("wb") as f:
            f.write(header)
            f.write(self._bits)

    @classmethod
    def load(cls, path: str) -> "BloomFilter":
        data = Path(path).read_bytes()
        header_size = struct.calcsize("<QII")
        m_bits, k, seed = struct.unpack("<QII", data[:header_size])
        bit_array = bytearray(data[header_size:])
        return cls(m_bits=m_bits, k=k, seed=seed, bit_array=bit_array)