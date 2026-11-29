"""Stable symbol-to-journal sharding for the full-market shadow runner."""
from hashlib import sha256


def assign_market_shards(symbols, p4_symbols=(), shard_count=32, max_symbols_per_shard=64):
    """Return deterministic shards; all configured P4 symbols share shard 0.

    Other symbols are assigned by a stable SHA-256 bucket, so adding a new
    symbol does not move existing symbols between journals. The shard count
    is part of the persistent deployment configuration and must not change
    after the first run.
    """
    universe = sorted(set(symbols))
    p4 = sorted(set(p4_symbols))
    if not universe:
        raise ValueError('Empty market universe')
    if len(p4) > 16:
        raise ValueError('P4 cohort is limited to 16 symbols in this evaluator')
    if not set(p4).issubset(universe):
        raise ValueError('P4 symbols must belong to the discovered market universe')
    if not 2 <= int(shard_count) <= 256:
        raise ValueError('shard_count must be between 2 and 256')
    if not 1 <= int(max_symbols_per_shard) <= 64:
        raise ValueError('max_symbols_per_shard must be between 1 and 64')

    buckets = {i: [] for i in range(int(shard_count))}
    if p4:
        buckets[0].extend(p4)
        reserved = set(p4)
        for symbol in universe:
            if symbol in reserved:
                continue
            slot = 1 + int.from_bytes(sha256(symbol.encode('utf-8')).digest()[:8], 'big') % (int(shard_count) - 1)
            buckets[slot].append(symbol)
    else:
        for symbol in universe:
            slot = int.from_bytes(sha256(symbol.encode('utf-8')).digest()[:8], 'big') % int(shard_count)
            buckets[slot].append(symbol)

    out = []
    for index in range(int(shard_count)):
        members = tuple(sorted(set(buckets[index])))
        if len(members) > int(max_symbols_per_shard):
            raise ValueError(
                f'Shard {index:02d} has {len(members)} symbols; limit is '
                f'{max_symbols_per_shard}. Use a fresh deployment root with a larger fixed shard_count.'
            )
        if members:
            cohort = tuple(p4) if index == 0 and p4 else ()
            out.append((index, members, cohort))
    return out
