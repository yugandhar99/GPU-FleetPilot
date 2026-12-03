import pytest
 
from fleetpilot.advanced.memory import Block, Memory


@pytest.mark.parametrize(("capacity", "reserve"), [(0, 0), (10, 10), (10, -1), (True, 0), (10, 1.5)])
def test_invalid_allocator_geometry(capacity, reserve):
    with pytest.raises(ValueError, match="capacity or headroom"):
        Memory(capacity, reserve)


@pytest.mark.parametrize("extent", [
    Block("a", "weights", -1, 1),
    Block("a", "weights", 0, 0),
    Block("a", "runtime", 7, 2),
    Block("", "kv", 0, 1),
    Block("a", "other", 0, 1),
])
def test_invalid_persisted_extent(extent):
    with pytest.raises(ValueError, match="extent"):
        Memory(10, 2, [extent])


def test_reserved_headroom_never_allocated():
    pool = Memory(16, 4)
    assert pool.allocate("model", "weights", 10)
    assert pool.allocate("model", "runtime", 2)
    assert not pool.allocate("job", "activation", 1)
    stats = pool.stats(2)
    assert stats["available_mib"] == 0
    assert stats["allocated_mib"] + stats["reserved_mib"] == 16
    assert stats["categories_mib"] == {"weights": 10, "runtime": 2, "activation": 0, "kv": 0}


def test_fragmented_extent_denies_contiguous_block_but_serves_paged_kv():
    pool = Memory(24, 0)
    for owner in ("free-a", "held", "free-b"):
        assert pool.allocate(owner, "runtime", 8)
    pool.release("free-a")
    pool.release("free-b")
    assert pool.stats(4)["fragmented_mib"] == 8
    assert pool.stats(4)["largest_free_mib"] == 8
    assert not pool.allocate("no-fit", "weights", 12)
    assert pool.allocate_pages("job", 4, 4)
    assert [block.start for block in pool.blocks if block.owner == "job"] == [0, 4, 16, 20]


def test_atomic_paged_allocation_failure_and_exclusive_transfer():
    pool = Memory(20, 2)
    assert pool.allocate("job", "activation", 4)
    assert not pool.allocate_pages("job", 4, 4)
    assert pool.stats(4)["categories_mib"]["kv"] == 0
    assert pool.allocate_pages("job", 3, 4)
    pool.transfer_pages("job", "prefix", 2)
    pool.release("job")
    assert pool.stats(4)["allocated_mib"] == 8
    assert all(block.owner == "prefix" and block.kind == "kv" for block in pool.blocks)
    pool.release("prefix")
    assert pool.gaps() == [(0, 18)]


def test_page_slivers_and_overlap_reporting():
    pool = Memory(24, 0, [Block("one", "runtime", 3, 5), Block("two", "runtime", 11, 8)])
    assert pool.stats(4)["available_mib"] == 11
    assert pool.stats(4)["available_pages"] == 1
    with pytest.raises(ValueError, match="overlapping"):
        Memory(10, 0, [Block("one", "runtime", 0, 5), Block("two", "runtime", 4, 3)])


@pytest.mark.parametrize("invalid", [0, -2, True])
def test_invalid_page_size_or_extent_request(invalid):
    pool = Memory(12, 1)
    with pytest.raises(ValueError):
        pool.allocate("x", "activation", invalid)
    with pytest.raises(ValueError):
        pool.allocate_pages("x", 1, invalid)
    with pytest.raises(ValueError):
        pool.stats(invalid)
