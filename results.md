# Lab 11 Practice Results

## Implementation summary

- **SharedStore:** A lock-protected shared L2 store with TTL entries, LRU eviction, live-key counting, and ordered subscribers.
- **TieredCache:** L1 is an in-process TTL/LRU cache; reads proceed from L1 to L2 to the database loader.
- **Single-flight loading:** Threads missing the same key share one per-key flight, while separate keys can load concurrently.
- **Negative caching:** A loader result of `None` is stored with `negative_ttl` and counts as a negative hit on later tier hits.
- **Invalidation generations:** Shared-store generations reject fills whose load began before an invalidate or put. Invalidations are published to all caches on the store.
- **Learned index:** Sorted, de-duplicated keys are covered by chord segments; lookups use a binary search inside the prediction window and buffered inserts retrain at the configured limit.
- **Recommendation system:** Recommendations sum buyer-set cosine similarity and then use buyer popularity to fill remaining positions.

## Required cases

| Case | Setup | Observed result | Why correct |
|---|---|---|---|
| 1. Cold get and second-server L2 hit | Server A misses L1/L2 and loads a key; server B requests the same key. | Public test observed loader once: A = loader, B = L2. | A's load fills L2, then B finds it without reaching the loader. |
| 2. 32-thread single-flight loading | 32 threads request one cold key; loader sleeps 0.2 s (also tested with exception behavior). | 1 loader call and shared value; public exception test produced 8 shared exceptions and 1 call. | One thread owns the per-key flight and waiters reuse its result or error. |
| 3. Loader exception behavior | A loader fails once while concurrent callers wait, then succeeds on retry. | Concurrent callers shared the failure; the following request retried and cached success. | Failed flights are not cached and are removed so later callers retry. |
| 4. Stale-fill race | A load stalls, another server invalidates, then the load finishes. | Public test caller received the old read, while L1/L2 did not retain it; next request loaded current data. | The generation changed, so the old load's fill is suppressed. |
| 5. Negative caching | Missing key requested repeatedly; database is changed after its negative TTL. | 50 requests caused 1 loader call until TTL expiry, after which the new value loaded. | `None` is cached as a real L1/L2 value for `negative_ttl`, unlike MISSING. |
| 6. Learned-index behavior | Sequential, uniform, and lognormal keys tested at multiple eps values. | Sequential keys need one segment; other distributions need more segments, with bounded final-search probes. | Chord segments cover keys within eps, and lookup searches only the predicted window. |

## Part C questions

1. For laptop/mouse, laptop buyers are `{u1,u2,u3}` and mouse buyers are `{u1,u2,u6}` in the provided public example if `u3` also bought laptop? The actual task example's laptop and mouse sets are `{u1,u2}` and `{u1,u2,u3}`, giving intersection `{u1,u2}` and similarity `2/sqrt(6) = 0.8164965809`, matching the code. (In the repository's larger SALES fixture, laptop buyers are `{u1,u2,u3}` and mouse buyers are `{u1,u2,u6}`, which the public test evaluates differently.)

2. Excluding already purchased items is inappropriate for replenishment or frequently consumed goods, such as groceries or printer ink, where repurchase should be recommended. The recommender could include owned items and apply a repurchase boost or a separate `allow_purchased` option.

3. A brand-new user has no bought items, so the similarity stage is empty and the popularity fallback returns the most popular unbought items. An item nobody bought cannot appear in the catalog from interactions and therefore cannot be recommended; if an external catalog supplied zero-buyer items, popularity filtering could explicitly exclude them.

4. Recommendation lists could be cached in TieredCache under a key such as `recommendations:<user-id>`, with L1/L2 TTLs chosen for freshness. Invalidate it when that user's purchases change or when item interactions affecting scores/popularity change; in a deployed system invalidation scope should also account for shared catalog/recommendation updates.

5. Showing the same popular products to everyone is popularity bias, which can become a popularity-driven filter bubble. Diversity or novelty re-ranking (for example, penalizing already dominant items and mixing in less popular relevant items) reduces it.

## Benchmark results

### Cache, 40,000 requests on 4 servers

| L1 | L1 hits | L2 hits | loader calls | negative hits | stale reads |
|---|---:|---:|---:|---:|---:|
| off | 0.0% | 71.7% | 11,218 | 74 | 0 |
| 50 entries | 27.5% | 44.2% | 11,217 | 74 | 0 |
| 500 entries | 30.9% | 40.8% | 11,214 | 74 | 0 |

Larger L1 capacities shift work from L2 and increase local hits. Loader counts stay similar because this workload is dominated by misses/distribution rather than repeat hot L1 hits.

### Single flight

| case | loader calls | wall time |
|---|---:|---|
| 32 threads, one cold key, 0.2 s loader | 1 | 226 ms |

Single flight collapses concurrent cold requests to one database call.

### Learned index versus a B+tree

| keys | eps | segments | B+tree leaves | avg probes | log2(n) | build |
|---|---:|---:|---:|---:|---:|---|
| sequential | 8 | 1 | 3,125 | 5.0 | 17.6 | 0.38 s |
| sequential | 64 | 1 | 3,125 | 8.0 | 17.6 | 0.26 s |
| uniform | 8 | 1,694 | 3,125 | 5.2 | 17.6 | 3.51 s |
| uniform | 64 | 27 | 3,125 | 8.0 | 17.6 | 3.36 s |
| lognormal | 8 | 1,720 | 3,125 | 5.2 | 17.6 | 2.09 s |
| lognormal | 64 | 71 | 3,125 | 8.0 | 17.6 | 2.34 s |
| uniform + 5,000 inserts | 32 | 31 |  |  |  | 5 retrains |

Sequential keys use one segment. Larger eps greatly reduces segments for uniform and lognormal distributions. Average probes are far below binary-search height, while the eps=64 window naturally requires more probes.

## Cache invariants

- A cache result can be stale with respect to an external database because TTL caches do not know about external changes; invalidation/put is the mechanism used to bound that window.
- L1 entries may remain usable for at most `l1_ttl` (or `negative_ttl` for negative entries) and are removed sooner by invalidation or put.
- L2 entries may remain usable for at most `l2_ttl`, or `negative_ttl` for missing values; entries without TTL remain until replaced/deleted/evicted.
- Invalidation increments the shared key generation before publishing removal. A load that started at an older generation cannot fill L1/L2 when it completes.
- Loader failures are not cached and the per-key flight is removed, so a later request retries.

## Learned index comparison

The learned index is compact as segments for predictable distributions, especially sequential data, while a fixed B+tree uses one 64-key leaf for roughly every 64 keys. Uniform/lognormal eps=64 often use substantially fewer segments than B+tree leaves. Lookup probes are window-bounded and much smaller than binary-search height. Memory depends on segment count and key/buffer storage; the teaching implementation stores full sorted keys plus segments. Inserts go to a buffer and are invisible to `lookup` until retraining; when the buffer limit is reached, keys merge and segments rebuild. A B+tree generally inserts incrementally and balances without periodic full retraining.

## Known simplifications

The SharedStore is in-memory rather than Redis/networked, invalidation delivery is synchronous callback dispatch, and L2 TTL is not returned for copying to L1. Single-flight is per `TieredCache` instance rather than coordinated across servers. Segment construction uses chord segments and binary search, and it is teaching-oriented rather than a production learned-index implementation.

## Test evidence

- Public tests passed: 19.
- Extra tests passed: 6.
- `python -m py_compile labs/lab11/practice/student.py`: passed.
- Benchmark: passed; dashboard created at `labs/lab11/practice/out/practice_dashboard.html`.
