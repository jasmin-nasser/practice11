"""Practice 11 implementation using only the Python standard library."""

import bisect
import math
import threading
import time
from collections import OrderedDict


MISSING = object()


class SharedStore:
    """The shared L2 tier, with TTL, LRU eviction, and pub/sub."""

    def __init__(self, clock=time.monotonic, max_keys=None):
        self.clock = clock
        self.max_keys = max_keys
        self._lock = threading.RLock()
        self._entries = {}
        self._lru = OrderedDict()
        self._subscribers = []
        self._versions = {}

    def _purge_expired(self, now):
        expired = [key for key, (_, expires) in self._entries.items()
                   if expires is not None and expires <= now]
        for key in expired:
            del self._entries[key]
            self._lru.pop(key, None)

    def get(self, key):
        with self._lock:
            self._purge_expired(self.clock())
            entry = self._entries.get(key)
            if entry is None:
                return MISSING
            self._lru.move_to_end(key)
            return entry[0]

    def set(self, key, value, ttl=None) -> None:
        with self._lock:
            now = self.clock()
            self._purge_expired(now)
            self._entries[key] = (value, None if ttl is None else now + ttl)
            self._lru.pop(key, None)
            self._lru[key] = None
            if self.max_keys is not None:
                while len(self._entries) > self.max_keys:
                    oldest = next(iter(self._lru))
                    del self._lru[oldest]
                    self._entries.pop(oldest, None)

    def delete(self, key) -> bool:
        with self._lock:
            self._purge_expired(self.clock())
            if key not in self._entries:
                return False
            del self._entries[key]
            self._lru.pop(key, None)
            return True

    def subscribe(self, callback) -> None:
        with self._lock:
            self._subscribers.append(callback)

    def publish(self, message) -> None:
        with self._lock:
            callbacks = list(self._subscribers)
        for callback in callbacks:
            callback(message)

    def _begin_change(self, key):
        with self._lock:
            self._versions[key] = self._versions.get(key, 0) + 1
            return self._versions[key]

    def _version(self, key):
        with self._lock:
            return self._versions.get(key, 0)


class TieredCache:
    """One application server's cache: L1 -> L2 -> loader."""

    def __init__(self, loader, store, clock=time.monotonic, l1_size=128,
                 l1_ttl=5.0, l2_ttl=60.0, negative_ttl=10.0):
        self.stats = {"l1_hits": 0, "l2_hits": 0, "loads": 0, "negative_hits": 0}
        self.last_tier = None
        self.loader = loader
        self.store = store
        self.clock = clock
        self.l1_size = l1_size
        self.l1_ttl = l1_ttl
        self.l2_ttl = l2_ttl
        self.negative_ttl = negative_ttl
        self._l1 = OrderedDict()
        self._l1_lock = threading.RLock()
        self._flights = {}
        self._flights_lock = threading.Lock()
        store.subscribe(self._invalidation_message)

    def _invalidation_message(self, message):
        if isinstance(message, tuple) and message and message[0] == "invalidate":
            self._remove_l1(message[1])

    def _remove_l1(self, key):
        with self._l1_lock:
            self._l1.pop(key, None)

    def _l1_get(self, key):
        with self._l1_lock:
            entry = self._l1.get(key)
            if entry is None:
                return False, None
            value, expires = entry
            if expires <= self.clock():
                del self._l1[key]
                return False, None
            self._l1.move_to_end(key)
            return True, value

    def _l1_set(self, key, value, ttl):
        with self._l1_lock:
            if self.l1_size <= 0:
                return
            self._l1[key] = (value, self.clock() + ttl)
            self._l1.move_to_end(key)
            while len(self._l1) > self.l1_size:
                self._l1.popitem(last=False)

    def get(self, key):
        found, value = self._l1_get(key)
        if found:
            self.last_tier = "L1"
            self.stats["l1_hits"] += 1
            if value is None:
                self.stats["negative_hits"] += 1
            return value

        value = self.store.get(key)
        if value is not MISSING:
            self.last_tier = "L2"
            self.stats["l2_hits"] += 1
            self._l1_set(key, value, self.l1_ttl)
            if value is None:
                self.stats["negative_hits"] += 1
            return value

        with self._flights_lock:
            flight = self._flights.get(key)
            if flight is None:
                flight = {"done": threading.Event(), "result": MISSING, "error": None}
                self._flights[key] = flight
                leader = True
            else:
                leader = False

        if not leader:
            flight["done"].wait()
            if flight["error"] is not None:
                raise flight["error"]
            return flight["result"]

        try:
            start_version = self.store._version(key)
            self.stats["loads"] += 1
            self.last_tier = "loader"
            loaded = self.loader(key)
            if self.store._version(key) == start_version:
                ttl = self.negative_ttl if loaded is None else self.l2_ttl
                self.store.set(key, loaded, ttl=ttl)
                self._l1_set(key, loaded, self.negative_ttl if loaded is None else self.l1_ttl)
            flight["result"] = loaded
            return loaded
        except BaseException as exc:
            flight["error"] = exc
            raise
        finally:
            flight["done"].set()
            with self._flights_lock:
                self._flights.pop(key, None)

    def put(self, key, value) -> None:
        self.store._begin_change(key)
        self._remove_l1(key)
        self.store.delete(key)
        self.store.publish(("invalidate", key))
        self.store.set(key, value, ttl=self.l2_ttl)
        self._l1_set(key, value, self.l1_ttl)

    def invalidate(self, key) -> None:
        self.store._begin_change(key)
        self._remove_l1(key)
        self.store.delete(key)
        self.store.publish(("invalidate", key))


class LearnedIndex:
    def __init__(self, keys, eps=32, buffer_limit=256):
        self.eps = eps
        self.buffer_limit = buffer_limit
        self.last_probes = 0
        self.retrains = 0
        self._keys = sorted(set(keys))
        self._buffer = []
        self._starts = []
        self.segments = []
        self._build_segments()

    def _build_segments(self):
        self.segments = []
        n = len(self._keys)
        i = 0
        while i < n:
            if i == n - 1:
                self.segments.append((self._keys[i], i, self._keys[i], i))
                break

            def chord_valid(end):
                x0, x1 = self._keys[i], self._keys[end]
                y0, y1 = i, end
                if x1 == x0:
                    return False
                return all(
                    abs(y0 + (self._keys[p] - x0) * (y1 - y0) / (x1 - x0) - p) <= self.eps
                    for p in range(i, end + 1)
                )

            if chord_valid(n - 1):
                self.segments.append((self._keys[i], i, self._keys[-1], n - 1))
                break
            lo, hi = i + 1, n - 1
            while lo < hi:
                mid = (lo + hi + 1) // 2
                if chord_valid(mid):
                    lo = mid
                else:
                    hi = mid - 1
            end = lo
            if end == i:
                end = i + 1
            self.segments.append((self._keys[i], i, self._keys[end], end))
            i = end
        self._starts = [s[0] for s in self.segments]

    def predict(self, key) -> int:
        if not self._keys:
            return 0
        pos = bisect.bisect_right(self._starts, key) - 1
        pos = min(max(pos, 0), len(self.segments) - 1)
        x0, y0, x1, y1 = self.segments[pos]
        if x1 == x0:
            return int(round(y0))
        return int(round(y0 + (key - x0) * (y1 - y0) / (x1 - x0)))

    def lookup(self, key):
        predicted = self.predict(key)
        lo = max(0, predicted - self.eps)
        hi = min(len(self._keys), predicted + self.eps + 1)
        left, right = lo, hi
        self.last_probes = 0
        while left < right:
            mid = (left + right) // 2
            self.last_probes += 1
            if mid >= len(self._keys):
                break
            if self._keys[mid] < key:
                left = mid + 1
            else:
                right = mid
        if left < len(self._keys) and left < hi and self._keys[left] == key:
            self.last_probes += 1
            return left
        return None

    def contains(self, key) -> bool:
        p = bisect.bisect_left(self._keys, key)
        if p < len(self._keys) and self._keys[p] == key:
            return True
        p = bisect.bisect_left(self._buffer, key)
        return p < len(self._buffer) and self._buffer[p] == key

    def insert(self, key) -> None:
        p = bisect.bisect_left(self._keys, key)
        if p < len(self._keys) and self._keys[p] == key:
            return
        p = bisect.bisect_left(self._buffer, key)
        if p < len(self._buffer) and self._buffer[p] == key:
            return
        self._buffer.insert(p, key)
        if len(self._buffer) >= self.buffer_limit:
            self._keys = sorted(set(self._keys) | set(self._buffer))
            self._buffer = []
            self.retrains += 1
            self._build_segments()

    def range(self, lo, hi) -> list:
        return sorted(k for k in set(self._keys) | set(self._buffer) if lo <= k < hi)

    def __len__(self) -> int:
        return len(self._keys) + len(self._buffer)


def item_similarity(interactions, a, b) -> float:
    """Cosine similarity of the sets of users who bought a and b."""
    buyers = {}
    for user, item in set(interactions):
        buyers.setdefault(item, set()).add(user)
    if not buyers.get(a) or not buyers.get(b):
        return 0.0
    if a == b:
        return 1.0
    return len(buyers[a] & buyers[b]) / math.sqrt(len(buyers[a]) * len(buyers[b]))


def recommend(interactions, user, n=5) -> list:
    """Items the user has not bought, by summed similarity, then popular items."""
    unique = set(interactions)
    buyers = {}
    for buyer, item in unique:
        buyers.setdefault(item, set()).add(buyer)
    bought = {item for buyer, item in unique if buyer == user}
    catalog = set(buyers)

    scores = {}
    for item in catalog - bought:
        score = sum(item_similarity(unique, owned, item) for owned in bought)
        if score > 0:
            scores[item] = score
    result = sorted(scores, key=lambda item: (-scores[item], item))[:max(0, n)]

    if len(result) < n:
        remaining = catalog - bought - set(result)
        result.extend(sorted(remaining, key=lambda item: (-len(buyers[item]), item))[:n - len(result)])
    return result
