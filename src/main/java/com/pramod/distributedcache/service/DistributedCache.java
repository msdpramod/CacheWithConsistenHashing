package com.pramod.distributedcache.service;

import com.pramod.distributedcache.exception.*;
import com.pramod.distributedcache.model.NodeStatus;
import com.pramod.distributedcache.node.CacheNode;
import com.pramod.distributedcache.ring.ConsistentHashRing;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The headline difference from the sibling Load Balancer project's
 * consistent hashing: that ring only ever decided which server would
 * handle a FUTURE request - nothing was ever "lost" by removing a
 * server, since no server held any state a client depended on. Here,
 * a key's data physically lives on specific nodes; if the ring
 * changes and nobody proactively moves that data, it becomes
 * unreachable even though it still technically exists somewhere.
 * {@link #rebalance} is what makes {@link #addNode} and
 * {@link #removeNode} safe: after either changes the ring, every
 * currently-stored key is re-evaluated against the NEW correct
 * replica set, and only the nodes whose ownership actually changed
 * for that key are touched - nodes that already correctly hold an
 * entry are left alone, preserving their LRU recency ordering for
 * everything that didn't move.
 *
 * <p>{@code get}/{@code put}/{@code delete} deliberately hold no lock
 * of their own - the same lesson from the sibling Circuit Breaker
 * project, reapplied to a third domain now. {@link ConsistentHashRing#replicasFor}
 * is self-locked and fast; each {@link CacheNode} is independently
 * self-locked. Two concurrent operations on keys mapping to different
 * nodes proceed in true parallel, which is the entire point of a
 * distributed cache. {@link #rebalance} DOES hold this instance's own
 * lock, since it's a genuinely multi-node coordinated operation - but
 * topology changes are rare compared to reads and writes, so this
 * trade-off only costs contention on the uncommon path.
 *
 * <p>Worth being honest about a real limitation rather than glossing
 * over it: this simplified rebalance is not linearizable with
 * concurrent reads. A {@code get} for a key that is mid-migration
 * during an in-progress rebalance could theoretically observe it as
 * momentarily missing until the migration for that specific key
 * completes. Real distributed caches address this with techniques
 * like hinted handoff or read-repair - genuinely separate, substantial
 * problems outside this project's scope.
 */
public final class DistributedCache {

    private final ConsistentHashRing ring;
    private final int replicationFactor;
    private final Map<String, CacheNode> nodesById = new HashMap<>();

    public DistributedCache(int virtualNodesPerPhysicalNode, int replicationFactor) {
        if (replicationFactor <= 0) {
            throw new InvalidReplicationFactorException("replicationFactor must be positive, got " + replicationFactor);
        }
        this.ring = ConsistentHashRing.withMd5Hashing(virtualNodesPerPhysicalNode);
        this.replicationFactor = replicationFactor;
    }

    public synchronized CacheNode addNode(String nodeId, int capacity) {
        if (nodesById.containsKey(nodeId)) {
            throw new DuplicateNodeException("A node with id " + nodeId + " already exists");
        }
        CacheNode node = new CacheNode(nodeId, capacity);
        nodesById.put(nodeId, node);
        ring.addNode(node);
        rebalance(null);
        return node;
    }

    public synchronized void removeNode(String nodeId) {
        CacheNode node = requireNode(nodeId);
        Map<String, String> departingData = node.snapshotEntries();
        ring.removeNode(node);
        nodesById.remove(nodeId);
        rebalance(departingData);
    }

    public synchronized void markDown(String nodeId) {
        requireNode(nodeId).setStatus(NodeStatus.DOWN);
    }

    public synchronized void markUp(String nodeId) {
        requireNode(nodeId).setStatus(NodeStatus.UP);
    }

    public void put(String key, String value) {
        List<CacheNode> replicas = ring.replicasFor(key, replicationFactor);
        boolean anyUp = false;
        for (CacheNode node : replicas) {
            if (node.status() == NodeStatus.UP) {
                anyUp = true;
                node.put(key, value);
            }
        }
        if (!anyUp) {
            throw new NoAvailableReplicaException("All replicas for key " + key + " are DOWN");
        }
    }

    public String get(String key) {
        List<CacheNode> replicas = ring.replicasFor(key, replicationFactor);
        boolean anyUp = false;
        for (CacheNode node : replicas) {
            if (node.status() == NodeStatus.UP) {
                anyUp = true;
                String value = node.get(key);
                if (value != null) {
                    return value;
                }
            }
        }
        if (!anyUp) {
            throw new NoAvailableReplicaException("All replicas for key " + key + " are DOWN");
        }
        return null;
    }

    public void delete(String key) {
        List<CacheNode> replicas = ring.replicasFor(key, replicationFactor);
        for (CacheNode node : replicas) {
            if (node.status() == NodeStatus.UP) {
                node.remove(key);
            }
        }
    }

    public synchronized int nodeCount() {
        return nodesById.size();
    }

    public synchronized CacheNode node(String nodeId) {
        return requireNode(nodeId);
    }

    private void rebalance(Map<String, String> extraEntries) {
        Map<String, String> allEntries = new HashMap<>();
        for (CacheNode node : nodesById.values()) {
            allEntries.putAll(node.snapshotEntries());
        }
        if (extraEntries != null) {
            allEntries.putAll(extraEntries);
        }

        for (Map.Entry<String, String> entry : allEntries.entrySet()) {
            List<CacheNode> correctReplicas = ring.replicasFor(entry.getKey(), replicationFactor);
            Set<String> correctIds = new HashSet<>();
            for (CacheNode node : correctReplicas) {
                correctIds.add(node.id());
            }

            for (CacheNode node : nodesById.values()) {
                boolean shouldHave = correctIds.contains(node.id());
                boolean has = node.containsKey(entry.getKey());
                if (shouldHave && !has) {
                    node.put(entry.getKey(), entry.getValue());
                } else if (!shouldHave && has) {
                    node.remove(entry.getKey());
                }
            }
        }
    }

    private CacheNode requireNode(String id) {
        CacheNode node = nodesById.get(id);
        if (node == null) {
            throw new NodeNotFoundException("No node found with id " + id);
        }
        return node;
    }
}
