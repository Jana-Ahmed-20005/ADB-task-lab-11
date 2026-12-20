
import bisect
from collections import OrderedDict
import heapq
import math
import threading
import time

MISSING = object()     


#Part A: the two-tier cache
class SharedStore:

    def __init__(self, clock=time.monotonic, max_keys=None):
        self.clock = clock
        self.max_keys = max_keys
        self._lock = threading.Lock()
        self._data = OrderedDict()   # key -> (value, expires_at)
        self._subs = []

    def _expired(self, expires_at) -> bool:
        return expires_at is not None and self.clock() >= expires_at

    def get(self, key):
        with self._lock:
            if key not in self._data:
                return MISSING
            value, expires_at = self._data[key]
            if self._expired(expires_at):
                del self._data[key]
                return MISSING
            self._data.move_to_end(key)
            return value

    def set(self, key, value, ttl=None) -> None:
        with self._lock:
            expires_at = None if ttl is None else self.clock() + ttl
            if key in self._data:
                self._data[key] = (value, expires_at)
                self._data.move_to_end(key)
                return

            if self.max_keys is not None:
                if self.max_keys <= 0:
                    return
                # Drop expired entries first so they never take up space
                for k in [k for k, (_, exp) in self._data.items() if self._expired(exp)]:
                    del self._data[k]
                while len(self._data) >= self.max_keys:
                    self._data.popitem(last=False)

            self._data[key] = (value, expires_at)

    def delete(self, key) -> bool:
        with self._lock:
            entry = self._data.pop(key, None)
            if entry is None:
                return False
            _, expires_at = entry
            return not self._expired(expires_at)

    def subscribe(self, callback) -> None:
        with self._lock:
            self._subs.append(callback)

    def publish(self, message) -> None:
        # Copy first so callbacks can safely call cache methods without deadlocking
        with self._lock:
            callbacks = list(self._subs)
        for callback in callbacks:
            callback(message)


class _Flight:
    
    def __init__(self):
        self.done = threading.Event()
        self.value = None
        self.error = None


class TieredCache:

    def __init__(self, loader, store, clock=time.monotonic, l1_size=128, l1_ttl=5.0, l2_ttl=60.0,
                 negative_ttl=10.0):
        self.loader = loader
        self.store = store
        self.clock = clock
        self.l1_size = l1_size
        self.l1_ttl = l1_ttl
        self.l2_ttl = l2_ttl
        self.negative_ttl = negative_ttl
        self.stats = {"l1_hits": 0, "l2_hits": 0, "loads": 0, "negative_hits": 0}
        self.last_tier = None

        self._lock = threading.Lock()
        self._l1 = OrderedDict()     # key -> (value, expires_at)
        self._inflight = {}          # key -> _Flight
        self._version = {}           # bumped on every invalidate/put
        self.store.subscribe(self._drop_local)

    def _drop_local(self, key) -> None:
        with self._lock:
            self._l1.pop(key, None)
            self._version[key] = self._version.get(key, 0) + 1

    def _l1_get(self, key):
        if key not in self._l1:
            return MISSING
        value, expires_at = self._l1[key]
        if self.clock() >= expires_at:
            del self._l1[key]
            return MISSING
        self._l1.move_to_end(key)
        return value

    def _l1_set(self, key, value, ttl) -> None:
        if self.l1_size <= 0:
            return
        expires_at = self.clock() + ttl
        if key in self._l1:
            self._l1[key] = (value, expires_at)
            self._l1.move_to_end(key)
            return
        while len(self._l1) >= self.l1_size:
            self._l1.popitem(last=False)
        self._l1[key] = (value, expires_at)

    def _record_hit(self, tier, value) -> None:
        key = "l1_hits" if tier == "L1" else "l2_hits"
        self.stats[key] += 1
        if value is None:
            self.stats["negative_hits"] += 1
        self.last_tier = tier

    def get(self, key):
        # 1. Check L1
        with self._lock:
            val = self._l1_get(key)
            if val is not MISSING:
                self._record_hit("L1", val)
                return val

        # 2. Check L2
        val = self.store.get(key)
        if val is not MISSING:
            ttl = self.negative_ttl if val is None else self.l1_ttl
            with self._lock:
                self._l1_set(key, val, ttl)
                self._record_hit("L2", val)
            return val

        # 3. Single flight: only one thread loads a missing key
        with self._lock:
            val = self._l1_get(key)
            if val is not MISSING:
                self._record_hit("L1", val)
                return val

            flight = self._inflight.get(key)
            if flight is None:
                flight = _Flight()
                self._inflight[key] = flight
                is_leader = True
                start_version = self._version.get(key, 0)
                self.stats["loads"] += 1
            else:
                is_leader = False

        if not is_leader:
            flight.done.wait()
            if flight.error is not None:
                raise flight.error
            self.last_tier = "loader"
            return flight.value

        try:
            value = self.loader(key)
        except BaseException as exc:
            with self._lock:
                flight.error = exc
                self._inflight.pop(key, None)
                flight.done.set()
            raise

        with self._lock:
            # Skip filling if an invalidate or put happened while loading
            if self._version.get(key, 0) == start_version:
                if value is None:
                    self._l1_set(key, None, self.negative_ttl)
                    self.store.set(key, None, ttl=self.negative_ttl)
                else:
                    self._l1_set(key, value, self.l1_ttl)
                    self.store.set(key, value, ttl=self.l2_ttl)
            flight.value = value
            self._inflight.pop(key, None)
            flight.done.set()
            self.last_tier = "loader"
            return value

    def put(self, key, value) -> None:
        self.store.set(key, value, ttl=self.l2_ttl)
        self.store.publish(key)
        with self._lock:
            self._l1_set(key, value, self.l1_ttl)

    def invalidate(self, key) -> None:
        self.store.delete(key)
        self.store.publish(key)


# Part B: an error-bounded learned index
class LearnedIndex:

    def __init__(self, keys, eps=32, buffer_limit=256):
        self.eps = eps
        self.buffer_limit = buffer_limit
        self.segments = []      # (start_key, slope, start_pos)
        self._starts = []       # start_key of each segment for bisect
        self._keys = sorted(keys)
        self._buffer = []
        self.last_probes = 0
        self.retrains = 0
        self._build()

    def _build(self) -> None:
        self.segments = []
        self._starts = []
        if not self._keys:
            return

        eps = self.eps
        x0, y0 = self._keys[0], 0
        lo_slope, hi_slope = -math.inf, math.inf

        for y in range(1, len(self._keys)):
            x = self._keys[y]
            dx = x - x0
            new_lo = max(lo_slope, (y - eps - y0) / dx)
            new_hi = min(hi_slope, (y + eps - y0) / dx)
            if new_lo <= new_hi:
                lo_slope, hi_slope = new_lo, new_hi
            else:
                # Pick the middle slope of the valid cone
                slope = 0.0 if lo_slope == -math.inf else (lo_slope + hi_slope) / 2.0
                self.segments.append((x0, slope, y0))
                self._starts.append(x0)
                x0, y0 = x, y
                lo_slope, hi_slope = -math.inf, math.inf

        slope = 0.0 if lo_slope == -math.inf else (lo_slope + hi_slope) / 2.0
        self.segments.append((x0, slope, y0))
        self._starts.append(x0)

    def predict(self, key) -> int:
        if not self._keys:
            return 0
        idx = max(0, bisect.bisect_right(self._starts, key) - 1)
        x0, slope, y0 = self.segments[idx]
        pos = round(y0 + slope * (key - x0))
        return max(0, min(len(self._keys) - 1, pos))

    def lookup(self, key):
        if not self._keys:
            self.last_probes = 0
            return None

        pred = self.predict(key)
        lo = max(0, pred - self.eps)
        hi = min(len(self._keys) - 1, pred + self.eps)

        probes = 0
        while lo <= hi:
            mid = (lo + hi) // 2
            probes += 1
            cur = self._keys[mid]
            if cur == key:
                self.last_probes = probes
                return mid
            if cur < key:
                lo = mid + 1
            else:
                hi = mid - 1
        self.last_probes = probes
        return None

    def contains(self, key) -> bool:
        if self.lookup(key) is not None:
            return True
        pos = bisect.bisect_left(self._buffer, key)
        return pos < len(self._buffer) and self._buffer[pos] == key

    def insert(self, key) -> None:
        if self.contains(key):
            return
        bisect.insort(self._buffer, key)
        if len(self._buffer) >= self.buffer_limit:
            self._keys = list(heapq.merge(self._keys, self._buffer))
            self._buffer.clear()
            self._build()
            self.retrains += 1

    def range(self, lo, hi) -> list:
        k_lo = bisect.bisect_left(self._keys, lo)
        k_hi = bisect.bisect_left(self._keys, hi)
        b_lo = bisect.bisect_left(self._buffer, lo)
        b_hi = bisect.bisect_left(self._buffer, hi)
        return list(heapq.merge(self._keys[k_lo:k_hi], self._buffer[b_lo:b_hi]))

    def __len__(self) -> int:
        return len(self._keys) + len(self._buffer)


# Part C: a simple recommender
def _buyers(interactions) -> dict:
    result = {}
    for user, item in interactions:
        result.setdefault(item, set()).add(user)
    return result


def _cosine(users_a, users_b) -> float:
    if not users_a or not users_b:
        return 0.0
    return len(users_a & users_b) / math.sqrt(len(users_a) * len(users_b))


def item_similarity(interactions, a, b) -> float:
    buyers = _buyers(interactions)
    return _cosine(buyers.get(a, set()), buyers.get(b, set()))


def recommend(interactions, user, n=5) -> list:
    buyers = _buyers(interactions)
    if n <= 0 or not buyers:
        return []

    bought = {item for item, users in buyers.items() if user in users}
    scores = {}
    for item, users in buyers.items():
        if item in bought:
            continue
        score = sum(_cosine(users, buyers[b]) for b in bought)
        if score > 0:
            scores[item] = score

    result = sorted(scores, key=lambda item: (-scores[item], item))
    if len(result) < n:
        used = bought | set(result)
        popular = sorted(
            (item for item in buyers if item not in used),
            key=lambda item: (-len(buyers[item]), item),
        )
        result.extend(popular[: n - len(result)])
    return result[:n]
