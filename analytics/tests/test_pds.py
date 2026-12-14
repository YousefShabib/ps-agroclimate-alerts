import pytest
from mawsim_pds import (
    BloomFilter,
    CountMinSketch,
    TopK,
    hll_precision_for_rsd,
    hll_memory_bytes,
)
from mawsim_pds.contracts_path import load_contracts


def test_contracts_load():
    schemas, thresholds = load_contracts()
    assert schemas is not None
    assert thresholds is not None


def test_bloom_filter(tmp_path):
    bf = BloomFilter.for_capacity(n=1000, p=0.01)
    res = bf.check_and_add_many(["id1", "id2", "id1", "id3", "id2"])
    assert res == [False, False, True, False, True]
    assert "id1" in bf
    assert "never_added" not in bf

    save_file = tmp_path / "bloom.bin"
    bf.save(str(save_file))
    loaded = BloomFilter.load(str(save_file))
    assert "id1" in loaded
    assert loaded.memory_bytes() == bf.memory_bytes()


def test_cms_and_topk():
    cms = CountMinSketch.for_error(eps=0.001, delta=0.01)
    assert (cms.width, cms.depth) == (2719, 5)
    topk = TopK(k=2, cms=cms)
    topk.update(["a", "a", "a", "b", "b", "c"])
    items = topk.items()
    assert items == [("a", 3), ("b", 2)]


def test_hll_helpers():
    assert hll_precision_for_rsd(0.05) == 9
    assert hll_precision_for_rsd(0.02) == 12
    assert hll_precision_for_rsd(0.01) == 14
    assert hll_memory_bytes(0.02) == 3072