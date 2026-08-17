package com.pramod.distributedcache;

import com.pramod.distributedcache.node.CacheNode;
import com.pramod.distributedcache.ring.ConsistentHashRing;
import com.pramod.distributedcache.service.DistributedCache;

import java.util.HashMap;
import java.util.Map;

/**
 * Run with: java -cp out com.pramod.distributedcache.DistributedCacheApplication
 */
public final class DistributedCacheApplication {

    public static void main(String[] args) {
        System.out.println("--- Hand-verified replica selection with a deterministic hash function ---");
        Map<String, Long> fixedHashes = new HashMap<>();
        CacheNode a = new CacheNode("A", 100);
        CacheNode b = new CacheNode("B", 100);
        CacheNode c = new CacheNode("C", 100);
        fixedHashes.put("A#0", 10L);
        fixedHashes.put("A#1", 20L);
        fixedHashes.put("B#0", 30L);
        fixedHashes.put("A#2", 40L);
        fixedHashes.put("C#0", 50L);
        fixedHashes.put("key5", 5L);
        fixedHashes.put("key45", 45L);
        ConsistentHashRing ring = new ConsistentHashRing(3, s -> fixedHashes.getOrDefault(s, 0L));
        ring.addNode(a);
        ring.addNode(b);
        ring.addNode(c);
        System.out.println("Ring {10:A,20:A,30:B,40:A,50:C}, key hash 5, R=2: "
                + ring.replicasFor("key5", 2) + " (expected [A, B])");
        System.out.println("Ring {10:A,20:A,30:B,40:A,50:C}, key hash 45, R=2: "
                + ring.replicasFor("key45", 2) + " (expected [C, A], wraps around)");

        System.out.println("\n--- LRU eviction on a single node ---");
        CacheNode node = new CacheNode("node1", 3);
        node.put("k1", "v1");
        node.put("k2", "v2");
        node.put("k3", "v3");
        node.get("k1"); // k1 is now most-recently-used; k2 is least
        node.put("k4", "v4"); // evicts k2
        System.out.println("After inserting k4 into a full 3-capacity node (k1 was just touched): "
                + node.snapshotEntries().keySet() + " (k2 should be evicted, not k1)");

        System.out.println("\n--- Distributed cache: put/get with replication, then rebalance on topology change ---");
        DistributedCache cache = new DistributedCache(100, 2);
        cache.addNode("n1", 1000);
        cache.addNode("n2", 1000);
        cache.addNode("n3", 1000);

        for (int i = 0; i < 20; i++) {
            cache.put("key" + i, "value" + i);
        }
        boolean allRetrievableBefore = true;
        for (int i = 0; i < 20; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) allRetrievableBefore = false;
        }
        System.out.println("All 20 keys retrievable with 3 nodes: " + allRetrievableBefore);

        cache.addNode("n4", 1000);
        boolean allRetrievableAfter = true;
        for (int i = 0; i < 20; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) allRetrievableAfter = false;
        }
        int n4Size = cache.node("n4").size();
        System.out.println("All 20 keys STILL retrievable after adding a 4th node (rebalanced): " + allRetrievableAfter);
        System.out.println("New node n4 actually received data during rebalancing: " + n4Size + " keys");

        System.out.println("\n--- Removing a node migrates its data instead of losing it ---");
        cache.removeNode("n1");
        boolean allRetrievableAfterRemoval = true;
        for (int i = 0; i < 20; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) allRetrievableAfterRemoval = false;
        }
        System.out.println("All 20 keys still retrievable after removing n1: " + allRetrievableAfterRemoval);

        System.out.println("\n--- A temporarily DOWN node is skipped for reads without triggering any migration ---");
        cache.markDown("n2");
        boolean stillWorks = true;
        for (int i = 0; i < 20; i++) {
            if (!("value" + i).equals(cache.get("key" + i))) stillWorks = false;
        }
        System.out.println("All keys still retrievable via other replicas while n2 is DOWN: " + stillWorks);
    }
}
