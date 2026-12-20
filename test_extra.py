import threading
import unittest

from student import MISSING, LearnedIndex, SharedStore, TieredCache


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class ExtraTests(unittest.TestCase):
    def test_lru_eviction_order(self):
        store = SharedStore(max_keys=3)
        store.set("a", 1)
        store.set("b", 2)
        store.set("c", 3)
        store.get("a")       # a is now most recent
        store.set("b", 20)   # updating b also refreshes it
        store.set("d", 4)    # c is the oldest, so it gets dropped

        self.assertIs(store.get("c"), MISSING)
        self.assertEqual(store.get("a"), 1)
        self.assertEqual(store.get("b"), 20)
        self.assertEqual(store.get("d"), 4)

    def test_loader_fails_then_works(self):
        calls = 0

        def flaky_loader(key):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("db down")
            return f"ok-{key}"

        store = SharedStore()
        cache = TieredCache(flaky_loader, store)

        with self.assertRaises(RuntimeError):
            cache.get("x")
        self.assertIs(store.get("x"), MISSING)

        self.assertEqual(cache.get("x"), "ok-x")
        self.assertEqual(cache.get("x"), "ok-x")
        self.assertEqual(calls, 2)
        self.assertEqual(cache.last_tier, "L1")

    def test_stale_fill_different_servers(self):
        clock = FakeClock()
        db = {"item": "old"}
        started = threading.Event()
        release = threading.Event()

        def slow_loader(key):
            value = db[key]
            started.set()
            release.wait(5)
            return value

        store = SharedStore(clock)
        server_a = TieredCache(slow_loader, store, clock)
        server_b = TieredCache(slow_loader, store, clock)
        seen = []

        t = threading.Thread(target=lambda: seen.append(server_b.get("item")))
        t.start()
        self.assertTrue(started.wait(5))

        db["item"] = "new"
        server_a.invalidate("item")
        release.set()
        t.join()

        self.assertEqual(seen, ["old"])
        self.assertIs(store.get("item"), MISSING)
        self.assertEqual(server_b.get("item"), "new")
        self.assertEqual(server_b.last_tier, "loader")
        self.assertEqual(server_a.get("item"), "new")
        self.assertEqual(server_a.last_tier, "L2")

    def test_learned_index_negative_and_single_key(self):
        one = LearnedIndex([42], eps=0, buffer_limit=2)
        self.assertEqual(one.lookup(42), 0)
        self.assertIsNone(one.lookup(41))
        self.assertEqual(len(one.segments), 1)

        idx = LearnedIndex([-100, -50, -10, 0, 50], eps=2, buffer_limit=3)
        idx.insert(-75)
        idx.insert(-10)   # already there, should be ignored
        self.assertEqual(len(idx), 6)
        self.assertTrue(idx.contains(-75))
        self.assertIsNone(idx.lookup(-75))
        self.assertEqual(idx.range(-80, 1), [-75, -50, -10, 0])

        idx.insert(-5)
        idx.insert(25)    # buffer hits 3 -> retrain
        self.assertEqual(idx.retrains, 1)
        self.assertEqual(idx.lookup(-75), 1)
        self.assertEqual(idx.lookup(-5), 4)

    def test_put_visible_on_other_server(self):
        clock = FakeClock()
        db = {"p1": "v1"}
        store = SharedStore(clock)
        server_a = TieredCache(lambda k: db[k], store, clock)
        server_b = TieredCache(lambda k: db[k], store, clock)

        server_b.get("p1")            # warm server_b L1 with v1
        server_a.put("p1", "v2")      # write-through from server_a

        self.assertEqual(server_a.get("p1"), "v2")
        self.assertEqual(server_a.last_tier, "L1")
        self.assertEqual(server_b.get("p1"), "v2")
        self.assertEqual(server_b.last_tier, "L2")


if __name__ == "__main__":
    unittest.main(verbosity=2)
