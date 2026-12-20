# Lab 11 Practice Task — Results

**Name:** Jana Ahmed  
**ID:** 202301800

## Quick design notes

- **`SharedStore`:** `OrderedDict` + `threading.Lock`. Stores `(value, expires_at)`. Moves keys to the end on `get`/`set`, removes expired keys before LRU eviction, and calls subscribers outside the lock.
- **`TieredCache`:** Bounded `OrderedDict` for L1, one `_Flight` event per loading key (single flight), and a per-key version counter bumped on every `invalidate`/`put` to block stale fills.
- **`LearnedIndex`:** Sorted key list + sorted insert buffer. Uses the greedy shrinking-cone method to store `(start_key, slope, start_pos)` segments.
- **Recommender:** Helper functions `_buyers` (buyer sets so duplicates count once) and `_cosine`.

## The 5 required cases

| # | Case | Outcome |
|---|------|---------|
| 1 | Cold `get`, then same key on server 2 | Server 1 calls loader (`last_tier = "loader"`) and fills L2 + L1. Server 2 hits L2 (`last_tier = "L2"`), fills its L1, and never calls the loader. |
| 2 | 32 threads on one cold key (0.2 s), and failing loader | Single flight makes **1** loader call in **214 ms** (vs. 32 without it). On error (8 threads), loader runs **1** time, all get the same error, nothing is cached, and the next `get` retries. |
| 3 | Stale-fill race | Server A loads old `17` (v0). DB updates to `777`. Server B calls `invalidate`, dropping L2 and bumping A's version to v1. A finishes, sees `v1 != v0`, and skips writing to L1/L2 (caller still gets `17`, next `get` loads `777`). |
| 4 | Missing key looked up 1,000 times | **1** loader call + 999 `negative_hits` (vs. 1,000 calls without negative caching). A newly added item stays `None` for up to `negative_ttl` unless invalidated or `put`. |
| 5 | Learned index on 200,000 keys | Sequential: **1** segment, **1.0** probe. Uniform: **1,035** (`eps=8`, **3.3** probes) / **17** (`eps=64`, **6.1** probes). Lognormal: **1,037** (**3.3** probes) / **60** (**6.1** probes). Much fewer than `log2(n) = 17.6`. |

## Benchmark results

### Cache (40,000 requests on 4 servers)

| L1 | L1 hits | L2 hits | loader calls | negative hits | stale reads |
|----|---------|---------|--------------|---------------|-------------|
| off | 0.0% | 71.7% | 11,218 | 74 | 0 |
| 50 entries | 27.5% | 44.2% | 11,217 | 74 | 0 |
| 500 entries | 30.9% | 40.8% | 11,214 | 74 | 0 |

Adding L1 keeps 27.5%–30.9% of reads inside each server's memory with **0 stale reads** and 74 avoided missing-key lookups.

### Single flight

| case | loader calls | wall time |
|------|--------------|-----------|
| 32 threads, one cold key, 0.2 s loader | 1 | 214 ms |

All 32 threads share one loader call and finish in about the time of a single DB read.

### Learned index vs. B+tree (64 keys/leaf)

| keys | eps | segments | B+tree leaves | avg probes | log2(n) | build |
|------|-----|----------|---------------|------------|---------|-------|
| sequential | 8 | 1 | 3,125 | 1.0 | 17.6 | 0.09 s |
| sequential | 64 | 1 | 3,125 | 1.0 | 17.6 | 0.10 s |
| uniform | 8 | 1,035 | 3,125 | 3.3 | 17.6 | 0.21 s |
| uniform | 64 | 17 | 3,125 | 6.1 | 17.6 | 0.19 s |
| lognormal | 8 | 1,037 | 3,125 | 3.3 | 17.6 | 0.10 s |
| lognormal | 64 | 60 | 3,125 | 6.1 | 17.6 | 0.11 s |
| uniform + 5,000 inserts | 32 | 20 | | | | 5 retrains |

Higher `eps` cuts segments sharply while keeping probes well below 17.6. At `buffer_limit = 1,000`, 5,000 inserts cause 5 retrains.

## Part C questions

1. **`laptop` and `mouse`:** Buyers are `{u1, u2, u3}` and `{u1, u2, u6}` (duplicate `u2` counts once). Overlap is `{u1, u2}`, so `2 / sqrt(3 * 3) = 2/3 ≈ 0.6667`, matching my code.
2. **Repeat purchases:** Shops like groceries or pharmacies sell things people re-buy (milk, toothpaste). I would drop the `item in bought` filter for those items and boost frequent purchases.
3. **New user & new item:** A new user gets the most popular items. A brand-new item with zero buyers can never be recommended since it is not in `interactions`.
4. **Caching recommendations:** Cache in `TieredCache` under `f"rec:{user}:{n}"`. Invalidate that key when the user buys something new, and let TTL refresh global trends.
5. **Popular-items fallback:** This is **popularity bias**. One simple fix is to mix in a few newer or less-popular items for variety.

## Invariants, B+tree & limits

- **Staleness:** After `invalidate`/`put`, old values are gone immediately and stale in-flight loads cannot refill them. Direct DB edits without invalidating can stay stale up to `l2_ttl` (or `negative_ttl`).
- **vs. B+tree:** A B+tree always uses 3,125 leaves here with in-place inserts; the learned index uses far fewer segments (1–60 at `eps=64`) and probes (1.0–6.1 vs. 17.6), but retrains on buffer full.
- **Limitations:** Runs in memory (no network Redis), integer keys only, full retrain on buffer limit, and recommender scores are computed on demand.

## Test runs

- `test_student.py`: **19/19 passed** (`0.924s`, `OK`)
- `test_extra.py`: **5/5 passed** (`0.001s`, `OK`)
