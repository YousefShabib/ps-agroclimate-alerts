"""Duplicate detection for Q1. Same interface as Beesan's mawsim_pds.BloomFilter."""
import os
import pickle
import warnings



class ExactSetDedup:
    """Exact dedup backed by a Python set. Contract stub until the Bloom filter is used."""



    def __init__(self):
        self._seen = set()

    def check_and_add_many(self, keys):
        """True = seen before (drop). Unseen keys are added; a repeat inside `keys` is also True."""
        out = []
        for k in keys:
            if k in self._seen:
                out.append(True)
            else:
                self._seen.add(k)
                out.append(False)
        return out

    def memory_bytes(self) -> int:
        import sys
        return sys.getsizeof(self._seen) + sum(sys.getsizeof(k) for k in self._seen)

    def save(self, path: str) -> None:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "wb") as f:
            pickle.dump(self._seen, f)

    @classmethod
    def load(cls, path: str) -> "ExactSetDedup":
        obj = cls()
        with open(path, "rb") as f:
            obj._seen = pickle.load(f)
        return obj


def make_dedup(kind: str = "bloom", n: int = 4_000_000, p: float = 0.01, path: str = None):
    """kind 'exact' | 'bloom'. Loads a saved filter from `path` if the file exists.
    If mawsim_pds is not installed, falls back to the exact set with a warning."""
    if kind == "bloom":
        try:
            from mawsim_pds import BloomFilter
        except ImportError:
            warnings.warn("mawsim_pds not installed: falling back to ExactSetDedup")
            kind = "exact"
        else:
            if path and os.path.exists(path):
                return BloomFilter.load(path), "bloom"
            return BloomFilter.for_capacity(n, p), "bloom"
    if path and os.path.exists(path):
        try:
            return ExactSetDedup.load(path), "exact"
        except Exception:
            pass
    return ExactSetDedup(), "exact"

