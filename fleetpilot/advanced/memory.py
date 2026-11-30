"""Contiguous VRAM extents with independently allocatable KV pages."""

from dataclasses import dataclass
from typing import Literal

Kind = Literal["weights", "runtime", "activation", "kv"]


@dataclass(frozen=True)
class Block:
    owner: str
    kind: Kind
    start: int
    size: int


class Memory:
    def __init__(self, capacity: int, headroom: int, blocks: list[Block] | None = None):
        if type(capacity) is not int or type(headroom) is not int or not 0 <= headroom < capacity:
            raise ValueError("invalid VRAM capacity or headroom")
        self.capacity = capacity
        self.headroom = headroom
        self.blocks = sorted(blocks or [], key=lambda block: block.start)
        self.validate()

    def validate(self) -> None:
        end = 0
        for block in self.blocks:
            if (type(block.start) is not int or type(block.size) is not int or block.start < end
                    or block.size <= 0 or block.start + block.size > self.capacity - self.headroom
                    or not block.owner or block.kind not in {"weights", "runtime", "activation", "kv"}):
                raise ValueError("invalid or overlapping VRAM extent")
            end = block.start + block.size

    def gaps(self) -> list[tuple[int, int]]:
        result = []
        start = 0
        for block in self.blocks:
            if block.start > start:
                result.append((start, block.start - start))
            start = block.start + block.size
        if start < self.capacity - self.headroom:
            result.append((start, self.capacity - self.headroom - start))
        return result

    def allocate(self, owner: str, kind: Kind, size: int) -> bool:
        if type(size) is not int or size < 1 or not owner or kind not in {"weights", "runtime", "activation", "kv"}:
            raise ValueError("invalid VRAM request")
        for start, available in self.gaps():
            if size <= available:
                self.blocks.append(Block(owner, kind, start, size))
                self.blocks.sort(key=lambda block: block.start)
                return True
        return False

    def allocate_pages(self, owner: str, count: int, page_mib: int) -> bool:
        if type(count) is not int or count < 0 or type(page_mib) is not int or page_mib < 1 or not owner:
            raise ValueError("invalid page request")
        additions = []
        for start, length in self.gaps():
            take = min(count - len(additions), length // page_mib)
            additions.extend(Block(owner, "kv", start + index * page_mib, page_mib)
                             for index in range(take))
            if len(additions) == count:
                break
        if len(additions) != count:
            return False
        self.blocks = sorted([*self.blocks, *additions], key=lambda block: block.start)
        return True

    def release(self, owner: str) -> None:
        self.blocks = [block for block in self.blocks if block.owner != owner]

    def transfer_pages(self, source: str, target: str, count: int) -> None:
        pages = [block for block in self.blocks if block.owner == source and block.kind == "kv"]
        if type(count) is not int or not target or not 0 <= count <= len(pages):
            raise ValueError("invalid page transfer")
        starts = {block.start for block in pages[:count]}
        self.blocks = [Block(target, "kv", block.start, block.size) if block.start in starts
                       else block for block in self.blocks]

    def stats(self, page_mib: int) -> dict:
        if type(page_mib) is not int or page_mib < 1:
            raise ValueError("invalid KV page size")
        categories = {kind: 0 for kind in ("weights", "runtime", "activation", "kv")}
        for block in self.blocks:
            categories[block.kind] += block.size
        sizes = [size for _, size in self.gaps()]
        free = sum(sizes)
        largest = max(sizes, default=0)
        return {"capacity_mib": self.capacity, "reserved_mib": self.headroom,
                "allocated_mib": sum(categories.values()), "available_mib": free,
                "largest_free_mib": largest, "fragmented_mib": free - largest,
                "available_pages": sum(size // page_mib for size in sizes), "categories_mib": categories}
