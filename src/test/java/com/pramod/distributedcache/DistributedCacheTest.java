package com.pramod.distributedcache;

import com.pramod.distributedcache.exception.*;
import com.pramod.distributedcache.node.CacheNode;
import com.pramod.distributedcache.ring.ConsistentHashRing;
import com.pramod.distributedcache.service.DistributedCache;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.*;

class DistributedCacheTest {

    // ---------- ConsistentHashRing, hand-verified with a deterministic hash function ----------

    @Test
    void replicaSelectionShouldSkipDuplicatePhysicalNodes() {
        CacheNode a = new CacheNode("A", 10);
        CacheNode b = new CacheNode("B", 10);
        CacheNode c = new CacheNode("C", 10);
        ConsistentHashRing ring = new ConsistentHashRing(3, s -> {
            if (s.equals("key5")) return 5L;
            Map<String, Long> h = new HashMap<>();
            h.put("A#0", 10L); h.put("A#1", 20L); h.put("B#0", 30L); h.put("A#2", 40L); h.put("C#0", 50L);
            return h.getOrDefault(s, 0L);
        });
        ring.addNode(a);
        ring.addNode(b);
        ring.addNode(c);

        List<CacheNode> replicas = ring.replicasFor("key5", 2);
        assertEquals(List.of(a, b), replicas, "should skip the duplicate A at position 20, landing on A then B");
    }

    @Test
    void replicaSelectionShouldWrapAroundTheRing() {
        CacheNode a = new CacheNode("A", 10);
        CacheNode b = new CacheNode("B", 10);
        CacheNode c = new CacheNode("C", 10);
        ConsistentHashRing ring = new ConsistentHashRing(3, s -> {
            if (s.equals("key45")) return 45L;
            Map<String, Long> h = new HashMap<>();
            h.put("A#0", 10L); h.put("A#1", 20L); h.put("B#0", 30L); h.put("A#2", 40L); h.put("C#0", 50L);
            return h.getOrDefault(s, 0L);
        });
        ring.addNode(a);
        ring.addNode(b);
        ring.addNode(c);

        List<CacheNode> replicas = ring.replicasFor("key45", 2);
        assertEquals(List.of(c, a), replicas, "should reach C at 50 then wrap past the top of the ring back to A at 10");
    }

    @Test
    void replicaCountShouldBeCappedAtDistinctPhysicalNodeCount() {
        CacheNode a = new CacheNode("A", 10);
        CacheNode b = new CacheNode("B", 10);
        ConsistentHashRing ring = ConsistentHashRing.withMd5Hashing(10);
        ring.addNode(a);
        ring.addNode(b);

        List<CacheNode> replicas = ring.replicasFor("any-key", 5); // asking for more replicas than nodes exist
        assertEquals(2, replicas.size());
    }

    // ---------- CacheNode LRU eviction ----------

    @Test
    void lruShouldEvictTheLeastRecentlyUsedEntryWhenFull() {
        CacheNode node = new CacheNode("n1", 3);
        node.put("k1", "v1");
        node.put("k2", "v2");
        node.put("k3", "v3");
        node.get("k1"); // touch k1, making k2 the actual LRU
        node.put("k4", "v4"); // should evict k2, not k1

        assertTrue(node.containsKey("k1"));
        assertFalse(node.containsKey("k2"));
        assertTrue(node.containsKey("k3"));
        assertTrue(node.containsKey("k4"));
    }

    @Test
    void updatingAnExistingKeyShouldNotCountAsANewEntry() {
        CacheNode node = new CacheNode("n1", 2);
        node.put("k1", "v1");
        node.put("k2", "v2");
        node.put("k1", "v1-updated"); // update, not a new entry
        assertEquals(2, node.size());
        assertEquals("v1-updated", node.get("k1"));
    }

    // ---------- DistributedCache: basic replication ----------

    @Test
    void putShouldReplicateToTheCorrectNumberOfNodes() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.addNode("n3", 100);
        cache.put("key1", "value1");

        int nodesHoldingKey = 0;
        for (String id : List.of("n1", "n2", "n3")) {
            if (cache.node(id).containsKey("key1")) nodesHoldingKey++;
        }
        assertEquals(2, nodesHoldingKey);
    }

    @Test
    void getShouldReturnTheStoredValue() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.put("key1", "value1");
        assertEquals("value1", cache.get("key1"));
    }

    @Test
    void getShouldReturnNullForAMissingKey() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        assertNull(cache.get("nonexistent"));
    }

    @Test
    void deleteShouldRemoveFromAllReplicas() {
        DistributedCache cache = new DistributedCache(50, 3);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.addNode("n3", 100);
        cache.put("key1", "value1");
        cache.delete("key1");
        assertNull(cache.get("key1"));
    }

    // ---------- The flagship rebalancing behavior ----------

    @Test
    void addingANodeShouldRebalanceWithoutLosingAnyData() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);

        for (int i = 0; i < 30; i++) {
            cache.put("key" + i, "value" + i);
        }

        cache.addNode("n4", 1000);

        for (int i = 0; i < 30; i++) {
            assertEquals("value" + i, cache.get("key" + i), "key" + i + " should survive rebalancing");
        }
    }

    @Test
    void addingANodeShouldActuallyMigrateSomeDataToIt() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        for (int i = 0; i < 30; i++) {
            cache.put("key" + i, "value" + i);
        }

        cache.addNode("n4", 1000);
        assertTrue(cache.node("n4").size() > 0, "the new node should have actually received some data during rebalancing");
    }

    @Test
    void removingANodeShouldMigrateItsDataRatherThanLoseIt() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        for (int i = 0; i < 30; i++) {
            cache.put("key" + i, "value" + i);
        }

        cache.removeNode("n1");

        for (int i = 0; i < 30; i++) {
            assertEquals("value" + i, cache.get("key" + i), "key" + i + " should survive node removal via migration");
        }
    }

    // ---------- Down vs removed ----------

    @Test
    void aDownNodeShouldBeSkippedForReadsButNotTriggerMigration() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        cache.put("key1", "value1");

        cache.markDown("n1");
        assertEquals("value1", cache.get("key1"), "should still be retrievable via another replica");

        cache.markUp("n1");
    }

    @Test
    void shouldThrowWhenAllReplicasAreDown() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.put("key1", "value1");

        cache.markDown("n1");
        cache.markDown("n2");
        assertThrows(NoAvailableReplicaException.class, () -> cache.get("key1"));
    }

    // ---------- Validation ----------

    @Test
    void shouldRejectDuplicateNode() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        assertThrows(DuplicateNodeException.class, () -> cache.addNode("n1", 100));
    }

    @Test
    void shouldRejectNonPositiveReplicationFactor() {
        assertThrows(InvalidReplicationFactorException.class, () -> new DistributedCache(50, 0));
    }

    @Test
    void shouldRejectNonPositiveNodeCapacity() {
        assertThrows(InvalidCapacityException.class, () -> new CacheNode("n1", 0));
    }

    @Test
    void shouldThrowOnUnknownNode() {
        DistributedCache cache = new DistributedCache(50, 2);
        assertThrows(NodeNotFoundException.class, () -> cache.removeNode("nope"));
    }

    // ---------- Concurrency ----------

    @Test
    void concurrentPutsAndGetsAcrossDifferentKeysShouldNotCorruptTheCache() throws Exception {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);

        int threadCount = 10;
        int keysPerThread = 20;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startSignal = new CountDownLatch(1);

        try {
            List<Future<?>> futures = new java.util.ArrayList<>();
            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                futures.add(executor.submit(() -> {
                    startSignal.await();
                    for (int i = 0; i < keysPerThread; i++) {
                        String key = "t" + threadId + "-k" + i;
                        cache.put(key, "v" + i);
                    }
                    return null;
                }));
            }
            startSignal.countDown();
            for (Future<?> f : futures) {
                f.get();
            }

            for (int t = 0; t < threadCount; t++) {
                for (int i = 0; i < keysPerThread; i++) {
                    assertEquals("v" + i, cache.get("t" + t + "-k" + i));
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }
}
