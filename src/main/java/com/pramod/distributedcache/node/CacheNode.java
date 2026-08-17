package com.pramod.distributedcache.node;

import com.pramod.distributedcache.exception.InvalidCapacityException;
import com.pramod.distributedcache.model.NodeStatus;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A single physical node's actual storage - a bounded-capacity LRU
 * cache, reusing the same O(1) doubly-linked-list + hashmap design
 * established in the sibling LRU/LFU Cache project (project 14),
 * rather than reinventing eviction logic here. Each node in a real
 * distributed cache has finite memory; when it's full, the least
 * recently used entry ON THAT NODE is evicted to make room, entirely
 * independently of what any other node in the cluster is doing.
 */
public final class CacheNode {

    private static final class Entry {
        final String key;
        String value;
        Entry prev;
        Entry next;

        Entry(String key, String value) {
            this.key = key;
            this.value = value;
        }
    }

    private final String id;
    private final int capacity;
    private final Map<String, Entry> entriesByKey = new HashMap<>();
    private final Entry head = new Entry(null, null);
    private final Entry tail = new Entry(null, null);
    private volatile NodeStatus status = NodeStatus.UP;

    public CacheNode(String id, int capacity) {
        if (capacity <= 0) {
            throw new InvalidCapacityException("Node capacity must be positive, got " + capacity);
        }
        this.id = id;
        this.capacity = capacity;
        head.next = tail;
        tail.prev = head;
    }

    public String id() {
        return id;
    }

    public NodeStatus status() {
        return status;
    }

    public void setStatus(NodeStatus status) {
        this.status = status;
    }

    public synchronized String get(String key) {
        Entry entry = entriesByKey.get(key);
        if (entry == null) {
            return null;
        }
        moveToFront(entry);
        return entry.value;
    }

    public synchronized void put(String key, String value) {
        Entry existing = entriesByKey.get(key);
        if (existing != null) {
            existing.value = value;
            moveToFront(existing);
            return;
        }
        if (entriesByKey.size() >= capacity) {
            Entry lru = tail.prev;
            unlink(lru);
            entriesByKey.remove(lru.key);
        }
        Entry created = new Entry(key, value);
        addToFront(created);
        entriesByKey.put(key, created);
    }

    public synchronized boolean containsKey(String key) {
        return entriesByKey.containsKey(key);
    }

    public synchronized void remove(String key) {
        Entry entry = entriesByKey.remove(key);
        if (entry != null) {
            unlink(entry);
        }
    }

    public synchronized int size() {
        return entriesByKey.size();
    }

    /** A point-in-time copy of every entry this node currently holds - used by rebalancing to salvage data before reshaping ownership. */
    public synchronized Map<String, String> snapshotEntries() {
        Map<String, String> snapshot = new LinkedHashMap<>();
        Entry current = head.next;
        while (current != tail) {
            snapshot.put(current.key, current.value);
            current = current.next;
        }
        return snapshot;
    }

    private void moveToFront(Entry entry) {
        unlink(entry);
        addToFront(entry);
    }

    private void addToFront(Entry entry) {
        entry.prev = head;
        entry.next = head.next;
        head.next.prev = entry;
        head.next = entry;
    }

    private void unlink(Entry entry) {
        entry.prev.next = entry.next;
        entry.next.prev = entry.prev;
    }

    @Override
    public String toString() {
        return id;
    }
}
