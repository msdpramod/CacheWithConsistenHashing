# Distributed Cache with Consistent Hashing — LLD Implementation

A complete, thread-safe distributed cache composing two building
blocks established earlier in this series — the LRU eviction design
from the Cache project and the consistent-hashing ring from the Load
Balancer project — into a genuinely new problem: a ring where losing
or gaining a node means real, stored data must physically migrate, or
it becomes unreachable.

## Problem Statement

Design and implement a **distributed cache**: keys are sharded across
a cluster of nodes via consistent hashing, each key is replicated to
N distinct physical nodes for fault tolerance, each node evicts via
LRU when full, and the cluster rebalances data correctly whenever a
node joins or leaves.

### Functional Requirements

1. **Sharding and replication**
   - A key's replica set is the N distinct physical nodes reached
     walking clockwise from the key's hash position on the ring,
     skipping any virtual node that maps to a physical node already
     selected.
   - `put` writes to every UP replica; `get` reads from the first UP
     replica that actually has the key; `delete` removes from every UP
     replica.

2. **Per-node eviction**
   - Each node has a bounded capacity; when full, a new key evicts
     that node's own least-recently-used entry, independently of every
     other node.

3. **Topology changes**
   - Adding a node must rebalance: every currently-stored key is
     re-evaluated against the new ring, and the new node actually
     receives whatever keys now belong to it.
   - Removing a node must migrate its data to the new correct owners
     before it's gone — data must never simply disappear because its
     node left.
   - A node can also be marked temporarily DOWN/UP without triggering
     any rebalancing at all — reads and writes skip it, but its data
     is presumed intact and untouched.

### Non-Functional Requirements

- **No data loss across any topology change** — every key stored
  before an add or remove must remain retrievable afterward.
- **Rebalancing must not disturb keys whose ownership didn't change**
  — only nodes whose relationship to a given key actually shifted are
  touched.
- **Thread safety**, including true parallelism for concurrent
  operations on different keys — a distributed cache is a domain where
  this matters centrally, not incidentally.

### Out of Scope (for this implementation)

- Linearizable consistency during an in-progress rebalance — stated
  honestly rather than glossed over: a `get` for a key that's
  mid-migration could theoretically miss it until that key's
  migration completes. Real systems use hinted handoff or read-repair
  for this, a genuinely separate, substantial problem.
- Quorum-based reads/writes (e.g. requiring W of N replicas to
  acknowledge a write) — this implementation writes to every available
  replica and reads the first one with the key, a simpler model than
  configurable quorum consistency.
- Incremental (non-full-rescan) rebalancing — real large-scale systems
  avoid rescanning every key on every topology change; this project
  prioritizes a clear, obviously-correct baseline over that
  optimization.

## Structure

```
src/main/java/com/pramod/distributedcache/
├── DistributedCacheApplication.java  # runnable demo (has a main method)
│
├── exception/                        # custom runtime exceptions
│   ├── NodeNotFoundException.java, DuplicateNodeException.java
│   ├── InvalidCapacityException.java, InvalidReplicationFactorException.java
│   └── NoAvailableReplicaException.java
│
├── model/
│   └── NodeStatus.java                # UP / DOWN
│
├── node/
│   └── CacheNode.java                 # bounded-capacity LRU store per node
│
├── ring/
│   └── ConsistentHashRing.java        # N-distinct-physical-node replica selection
│
└── service/
    └── DistributedCache.java          # the aggregate root

src/test/java/com/pramod/distributedcache/
├── DistributedCacheTest.java          # JUnit 5 suite
└── ManualVerification.java            # plain-assertion runner (no JUnit needed)
```

## Flow of Implementation

```
├── NodeStatus.java
├── CacheNode.java                                                # LRU store
├── ConsistentHashRing.java                                       # replica selection
├── NodeNotFoundException.java, DuplicateNodeException.java,
│   InvalidCapacityException.java, InvalidReplicationFactorException.java,
│   NoAvailableReplicaException.java
├── DistributedCache.java          # the aggregate root
└── DistributedCacheApplication.java  # runnable demo (has a main method)
```

## Design notes (things an interviewer will probe)

- **This composes two building blocks established earlier in this
  series rather than reinventing either.** `CacheNode` reuses the same
  O(1) doubly-linked-list + hashmap LRU design from the sibling
  LRU/LFU Cache project; `ConsistentHashRing` reuses the same
  virtual-node ring mechanics from the sibling Load Balancer project.
  The actual new work in this project is in how those two pieces
  combine with replication and rebalancing - not in re-deriving either
  one from scratch.
- **The genuine difference from the Load Balancer's consistent
  hashing, stated explicitly rather than left implicit:** that ring
  only ever decided which server would handle a FUTURE request -
  nothing was lost by removing a server, since servers held no state a
  client depended on. Here, a key's data physically lives on specific
  nodes; if the ring changes and nobody proactively moves that data,
  it becomes unreachable even though it technically still exists
  somewhere. `rebalance()` is the entire reason `addNode`/`removeNode`
  are safe.
- **N-distinct-physical-node replica selection was hand-verified
  against a deterministic hash function before ever touching MD5.**
  Ring {10:A, 20:A, 30:B, 40:A, 50:C}, key hash 5, replication factor
  2: walking clockwise hits A (10), then A again (20, skipped - already
  selected), then B (30) - result [A, B], not miscounting the
  duplicate A as a second replica. A second case (key hash 45) verifies
  wrap-around: C (50), then past the top of the ring back to A (10) -
  result [C, A]. Both are exact, reproducible assertions in
  `replicaSelectionShouldSkipDuplicatePhysicalNodes` and
  `replicaSelectionShouldWrapAroundTheRing`, not just "seems to work"
  observations against real hash output.
- **Rebalancing only touches nodes whose ownership of a given key
  actually changed** - for every currently-stored key, the correct
  replica set is recomputed against the new ring, and a node is only
  written to or removed from if its relationship to that SPECIFIC key
  changed. A node that already correctly holds an entry is left
  completely alone, so its LRU recency ordering for everything that
  didn't move is undisturbed by a topology change elsewhere in the
  cluster.
- **`get`/`put`/`delete` hold no lock of their own - the same lesson
  from the sibling Circuit Breaker project, reapplied to a third
  domain now.** `ConsistentHashRing.replicasFor` is self-locked and
  fast; each `CacheNode` is independently self-locked. Two concurrent
  operations on keys that map to different nodes proceed in genuinely
  true parallel - the entire point of a distributed cache.
  `rebalance()` DOES hold the cache's own lock, since it's inherently
  a coordinated, multi-node operation, but that cost only applies to
  the rare topology-change path, not to ordinary reads and writes.
- **DOWN and removed are deliberately different concepts with
  different consequences, not two names for the same thing.** Marking
  a node DOWN is a lightweight signal that skips it for reads and
  writes without touching a single byte of stored data - the
  assumption is that the node's data is still intact, just temporarily
  unreachable (a network blip, a restart). Only an actual
  `removeNode()` triggers real data migration, because only then is
  the node's data genuinely gone unless it's proactively salvaged.

## Run the demo (no external dependencies)

```bash
javac -d out $(find src/main/java -name "*.java")
java -cp out com.pramod.distributedcache.DistributedCacheApplication
```

## Run the tests (requires Maven + internet access to Maven Central)

```bash
mvn test
```

## Run the demo via Maven

```bash
mvn compile exec:java
```
