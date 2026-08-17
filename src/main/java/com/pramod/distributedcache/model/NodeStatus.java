package com.pramod.distributedcache.model;

/** UP/DOWN is deliberately separate from a node being removed from the cluster - DOWN is temporary (data presumed intact, just unreachable) and never triggers rebalancing; only an actual removeNode() does. */
public enum NodeStatus {
    UP,
    DOWN
}
