import threading
import time
import unittest

from student import MISSING, LearnedIndex, SharedStore, TieredCache, recommend


class ExtraTests(unittest.TestCase):
    def test_shared_store_lru_eviction_order(self):
        store = SharedStore(max_keys=3)
        store.set("a", 1)
        store.set("b", 2)
        store.set("c", 3)
        store.get("a")
        store.set("d", 4)
        self.assertIs(store.get("b"), MISSING)
        self.assertEqual(store.get("a"), 1)
        self.assertEqual(store.get("c"), 3)
        self.assertEqual(store.get("d"), 4)

    def test_loader_failure_then_success(self):
        calls = [0]

        def loader(key):
            calls[0] += 1
            if calls[0] == 1:
                raise RuntimeError("temporary")
            return "ok"

        cache = TieredCache(loader, SharedStore())
        with self.assertRaises(RuntimeError):
            cache.get("k")
        self.assertEqual(cache.get("k"), "ok")
        self.assertEqual(calls[0], 2)

    def test_stale_fill_from_another_server(self):
        gate = threading.Event()
        calls = [0]
        changed = [False]

        def loader(key):
            calls[0] += 1
            if calls[0] == 1:
                gate.wait(5)
                return "old"
            return "new"

        store = SharedStore()
        a = TieredCache(loader, store)
        b = TieredCache(lambda key: "new", store)
        result = []
        thread = threading.Thread(target=lambda: result.append(a.get("k")))
        thread.start()
        time.sleep(0.05)
        b.invalidate("k")
        changed[0] = True
        gate.set()
        thread.join()
        self.assertEqual(result, ["old"])
        self.assertIs(store.get("k"), MISSING)
        self.assertEqual(a.get("k"), "new")

    def test_learned_index_duplicate_and_empty_inserts(self):
        index = LearnedIndex([], eps=4, buffer_limit=2)
        index.insert(5)
        index.insert(5)
        self.assertEqual(len(index), 1)
        index.insert(1)
        self.assertEqual(index.retrains, 1)
        self.assertEqual(index.lookup(1), 0)
        self.assertEqual(index.lookup(5), 1)

    def test_put_is_visible_to_other_server(self):
        store = SharedStore()
        a = TieredCache(lambda key: None, store)
        b = TieredCache(lambda key: None, store)
        b.get("k")
        a.put("k", {"price": 42})
        self.assertEqual(b.get("k"), {"price": 42})
        self.assertEqual(b.last_tier, "L2")

    def test_recommendation_duplicate_new_user_and_ties(self):
        interactions = [("u1", "b"), ("u1", "b"), ("u2", "b"),
                        ("u2", "a"), ("u3", "c")]
        self.assertEqual(recommend(interactions, "new", 3), ["b", "a", "c"])
        self.assertEqual(recommend(interactions, "u1", 10), ["a", "c"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
