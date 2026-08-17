package com.pramod.distributedcache;

import com.pramod.distributedcache.exception.*;
import com.pramod.distributedcache.node.CacheNode;
import com.pramod.distributedcache.ring.ConsistentHashRing;
import com.pramod.distributedcache.service.DistributedCache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public class ManualVerification {

    static int passed = 0;
    static int failed = 0;

    public static void main(String[] args) throws Exception {
        replicaSelectionShouldSkipDuplicatePhysicalNodes();
        replicaSelectionShouldWrapAroundTheRing();
        replicaCountShouldBeCappedAtDistinctPhysicalNodeCount();
        lruShouldEvictTheLeastRecentlyUsedEntryWhenFull();
        updatingAnExistingKeyShouldNotCountAsANewEntry();
        putShouldReplicateToTheCorrectNumberOfNodes();
        getShouldReturnTheStoredValue();
        getShouldReturnNullForAMissingKey();
        deleteShouldRemoveFromAllReplicas();
        addingANodeShouldRebalanceWithoutLosingAnyData();
        addingANodeShouldActuallyMigrateSomeDataToIt();
        removingANodeShouldMigrateItsDataRatherThanLoseIt();
        aDownNodeShouldBeSkippedForReadsButNotTriggerMigration();
        shouldThrowWhenAllReplicasAreDown();
        shouldRejectDuplicateNode();
        shouldRejectNonPositiveReplicationFactor();
        shouldRejectNonPositiveNodeCapacity();
        shouldThrowOnUnknownNode();
        concurrentPutsAndGetsAcrossDifferentKeysShouldNotCorruptTheCache();

        System.out.println("\n" + passed + " passed, " + failed + " failed");
        if (failed > 0) System.exit(1);
    }

    static void check(String name, boolean condition) {
        if (condition) { passed++; System.out.println("PASS  " + name); }
        else { failed++; System.out.println("FAIL  " + name); }
    }

    static void replicaSelectionShouldSkipDuplicatePhysicalNodes() {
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
        check("replicaSelectionShouldSkipDuplicatePhysicalNodes", replicas.equals(List.of(a, b)));
    }

    static void replicaSelectionShouldWrapAroundTheRing() {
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
        check("replicaSelectionShouldWrapAroundTheRing", replicas.equals(List.of(c, a)));
    }

    static void replicaCountShouldBeCappedAtDistinctPhysicalNodeCount() {
        CacheNode a = new CacheNode("A", 10);
        CacheNode b = new CacheNode("B", 10);
        ConsistentHashRing ring = ConsistentHashRing.withMd5Hashing(10);
        ring.addNode(a);
        ring.addNode(b);
        List<CacheNode> replicas = ring.replicasFor("any-key", 5);
        check("replicaCountShouldBeCappedAtDistinctPhysicalNodeCount", replicas.size() == 2);
    }

    static void lruShouldEvictTheLeastRecentlyUsedEntryWhenFull() {
        CacheNode node = new CacheNode("n1", 3);
        node.put("k1", "v1");
        node.put("k2", "v2");
        node.put("k3", "v3");
        node.get("k1");
        node.put("k4", "v4");
        check("lruShouldEvictTheLeastRecentlyUsedEntryWhenFull",
                node.containsKey("k1") && !node.containsKey("k2") && node.containsKey("k3") && node.containsKey("k4"));
    }

    static void updatingAnExistingKeyShouldNotCountAsANewEntry() {
        CacheNode node = new CacheNode("n1", 2);
        node.put("k1", "v1");
        node.put("k2", "v2");
        node.put("k1", "v1-updated");
        check("updatingAnExistingKeyShouldNotCountAsANewEntry",
                node.size() == 2 && "v1-updated".equals(node.get("k1")));
    }

    static void putShouldReplicateToTheCorrectNumberOfNodes() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.addNode("n3", 100);
        cache.put("key1", "value1");
        int count = 0;
        for (String id : List.of("n1", "n2", "n3")) {
            if (cache.node(id).containsKey("key1")) count++;
        }
        check("putShouldReplicateToTheCorrectNumberOfNodes", count == 2);
    }

    static void getShouldReturnTheStoredValue() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.put("key1", "value1");
        check("getShouldReturnTheStoredValue", "value1".equals(cache.get("key1")));
    }

    static void getShouldReturnNullForAMissingKey() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        check("getShouldReturnNullForAMissingKey", cache.get("nonexistent") == null);
    }

    static void deleteShouldRemoveFromAllReplicas() {
        DistributedCache cache = new DistributedCache(50, 3);
        cache.addNode("n1", 100);
        cache.addNode("n2", 100);
        cache.addNode("n3", 100);
        cache.put("key1", "value1");
        cache.delete("key1");
        check("deleteShouldRemoveFromAllReplicas", cache.get("key1") == null);
    }

    static void addingANodeShouldRebalanceWithoutLosingAnyData() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        for (int i = 0; i < 30; i++) cache.put("key" + i, "value" + i);
        cache.addNode("n4", 1000);
        boolean ok = true;
        for (int i = 0; i < 30; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) ok = false;
        }
        check("addingANodeShouldRebalanceWithoutLosingAnyData", ok);
    }

    static void addingANodeShouldActuallyMigrateSomeDataToIt() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        for (int i = 0; i < 30; i++) cache.put("key" + i, "value" + i);
        cache.addNode("n4", 1000);
        check("addingANodeShouldActuallyMigrateSomeDataToIt", cache.node("n4").size() > 0);
    }

    static void removingANodeShouldMigrateItsDataRatherThanLoseIt() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        for (int i = 0; i < 30; i++) cache.put("key" + i, "value" + i);
        cache.removeNode("n1");
        boolean ok = true;
        for (int i = 0; i < 30; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) ok = false;
        }
        check("removingANodeShouldMigrateItsDataRatherThanLoseIt", ok);
    }

    static void aDownNodeShouldBeSkippedForReadsButNotTriggerMigration() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);
        cache.put("key1", "value1");
        cache.markDown("n1");
        boolean ok = "value1".equals(cache.get("key1"));
        cache.markUp("n1");
        check("aDownNodeShouldBeSkippedForReadsButNotTriggerMigration", ok);
    }

    static void shouldThrowWhenAllReplicasAreDown() {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.put("key1", "value1");
        cache.markDown("n1");
        cache.markDown("n2");
        boolean threw = false;
        try { cache.get("key1"); } catch (NoAvailableReplicaException e) { threw = true; }
        check("shouldThrowWhenAllReplicasAreDown", threw);
    }

    static void shouldRejectDuplicateNode() {
        DistributedCache cache = new DistributedCache(50, 2);
        cache.addNode("n1", 100);
        boolean threw = false;
        try { cache.addNode("n1", 100); } catch (DuplicateNodeException e) { threw = true; }
        check("shouldRejectDuplicateNode", threw);
    }

    static void shouldRejectNonPositiveReplicationFactor() {
        boolean threw = false;
        try { new DistributedCache(50, 0); } catch (InvalidReplicationFactorException e) { threw = true; }
        check("shouldRejectNonPositiveReplicationFactor", threw);
    }

    static void shouldRejectNonPositiveNodeCapacity() {
        boolean threw = false;
        try { new CacheNode("n1", 0); } catch (InvalidCapacityException e) { threw = true; }
        check("shouldRejectNonPositiveNodeCapacity", threw);
    }

    static void shouldThrowOnUnknownNode() {
        DistributedCache cache = new DistributedCache(50, 2);
        boolean threw = false;
        try { cache.removeNode("nope"); } catch (NodeNotFoundException e) { threw = true; }
        check("shouldThrowOnUnknownNode", threw);
    }

    static void concurrentPutsAndGetsAcrossDifferentKeysShouldNotCorruptTheCache() throws Exception {
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);

        int threadCount = 10;
        int keysPerThread = 20;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startSignal = new CountDownLatch(1);

        try {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                futures.add(executor.submit(() -> {
                    startSignal.await();
                    for (int i = 0; i < keysPerThread; i++) {
                        cache.put("t" + threadId + "-k" + i, "v" + i);
                    }
                    return null;
                }));
            }
            startSignal.countDown();
            for (Future<?> f : futures) {
                f.get();
            }

            boolean ok = true;
            for (int t = 0; t < threadCount; t++) {
                for (int i = 0; i < keysPerThread; i++) {
                    if (!("v" + i).equals(cache.get("t" + t + "-k" + i))) ok = false;
                }
            }
            check("concurrentPutsAndGetsAcrossDifferentKeysShouldNotCorruptTheCache", ok);
        } finally {
            executor.shutdownNow();
        }
    }
}
