"""T17: the Bloom dedup keeps every unique reading and drops every injected duplicate (10,000 readings)."""
import random
import pytest

pytest.importorskip("mawsim_pds")
from mawsim_streaming.dedup import make_dedup


def test_bloom_drops_all_duplicates_and_loses_no_unique(tmp_path):
    rng = random.Random(1)
    uniques = [f"S{i % 200:04d}|2021-12-01T00:00:00Z|{i}" for i in range(10_000)]
    dedup, kind = make_dedup("bloom", 4_000_000, 0.01)
    assert kind == "bloom"
    kept, injected = [], 0
    for b in range(20):
        batch = uniques[b * 500:(b + 1) * 500]
        dups = [rng.choice(uniques[:(b + 1) * 500]) for _ in range(25)]
        injected += len(dups)
        keys = batch + dups
        seen = dedup.check_and_add_many(keys)
        kept += [k for k, s in zip(keys, seen) if not s]
    assert injected == 500
    assert len(kept) == len(set(kept)) == 10_000
    assert set(kept) == set(uniques)

    path = str(tmp_path / "bloom.bin")
    dedup.save(path)
    again, kind2 = make_dedup("bloom", 4_000_000, 0.01, path)
    assert kind2 == "bloom" and again.check_and_add_many([uniques[0], "never-seen"]) == [True, False]


