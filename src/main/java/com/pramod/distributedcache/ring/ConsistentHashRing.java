package com.pramod.distributedcache.ring;

import com.pramod.distributedcache.node.CacheNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.function.ToLongFunction;

/**
 * A different problem than the sibling Load Balancer project's ring:
 * that ring picked exactly ONE server per request, a purely stateless
 * routing decision. Here, {@link #replicasFor} must pick N DISTINCT
 * PHYSICAL nodes for a key - walking the ring clockwise from the
 * key's hash and skipping any virtual node that maps to a physical
 * node already selected, since a key must never be replicated twice
 * onto the same physical node even if that node happens to own
 * several nearby virtual points. Hand-traced against a fully
 * deterministic hash function before ever touching MD5: ring
 * {10:A, 20:A, 30:B, 40:A, 50:C}, key hash 5, replication factor 2
 * correctly yields [A, B] - the duplicate A at 20 is skipped, not
 * counted as a second replica.
 *
 * <p>The hash function is injectable specifically so tests can build
 * a fully predictable ring layout rather than depending on where a
 * real hash function happens to place things - the same testability
 * pattern used for the Cards project's shuffle strategies taking a
 * {@code Random} parameter.
 */
public final class ConsistentHashRing {

    private final int virtualNodesPerPhysicalNode;
    private final ToLongFunction<String> hashFunction;
    private final NavigableMap<Long, CacheNode> ring = new TreeMap<>();

    public ConsistentHashRing(int virtualNodesPerPhysicalNode, ToLongFunction<String> hashFunction) {
        this.virtualNodesPerPhysicalNode = virtualNodesPerPhysicalNode;
        this.hashFunction = hashFunction;
    }

    public static ConsistentHashRing withMd5Hashing(int virtualNodesPerPhysicalNode) {
        return new ConsistentHashRing(virtualNodesPerPhysicalNode, ConsistentHashRing::md5Hash);
    }

    public synchronized void addNode(CacheNode node) {
        for (int v = 0; v < virtualNodesPerPhysicalNode; v++) {
            ring.put(hashFunction.applyAsLong(node.id() + "#" + v), node);
        }
    }

    public synchronized void removeNode(CacheNode node) {
        for (int v = 0; v < virtualNodesPerPhysicalNode; v++) {
            ring.remove(hashFunction.applyAsLong(node.id() + "#" + v));
        }
    }

    /** The N distinct physical nodes reached walking clockwise from the key's hash, wrapping around the ring if needed. */
    public synchronized List<CacheNode> replicasFor(String key, int replicationFactor) {
        if (ring.isEmpty()) {
            return List.of();
        }
        long keyHash = hashFunction.applyAsLong(key);

        List<CacheNode> ordered = new ArrayList<>();
        ordered.addAll(ring.tailMap(keyHash, true).values());
        ordered.addAll(ring.headMap(keyHash, false).values());

        int distinctPhysicalNodes = (int) ring.values().stream().map(CacheNode::id).distinct().count();
        int target = Math.min(replicationFactor, distinctPhysicalNodes);

        List<CacheNode> replicas = new ArrayList<>();
        Set<String> seenIds = new HashSet<>();
        for (CacheNode candidate : ordered) {
            if (replicas.size() >= target) {
                break;
            }
            if (seenIds.add(candidate.id())) {
                replicas.add(candidate);
            }
        }
        return replicas;
    }

    public synchronized int distinctPhysicalNodeCount() {
        return (int) ring.values().stream().map(CacheNode::id).distinct().count();
    }

    private static long md5Hash(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            byte[] bytes = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            long result = 0;
            for (int i = 0; i < 8; i++) {
                result = (result << 8) | (bytes[i] & 0xFF);
            }
            return result;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 should always be available", e);
        }
    }
}
