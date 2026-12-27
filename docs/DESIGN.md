# NimbusFS technical design

## What it simulates

NimbusFS models how a cloud block storage service hands out volumes. The closest real system is [OpenStack Cinder](https://docs.openstack.org/cinder/latest/) with its LVM driver: an API accepts volume requests, and a service on the storage node carves them out of an LVM volume group.

![NimbusFS side by side with the system it simulates](simulation-vs-real.svg)

| LVM step | In NimbusFS | Real or simulated |
|---|---|---|
| `pvcreate` | Creates an image file of the disk's size | The file is real, but it is never initialised as a physical volume |
| `vgcreate`, `vgextend` | Adds the disk to an in-memory volume group | Simulated |
| `lvcreate` | Reserves capacity and returns a path | Simulated; nothing exists at the path |
| Adding a disk when space is low | The orchestrator does it automatically | Working logic, simulated disk |

## Components

| Component | Code | Responsibility |
|---|---|---|
| Orchestrator | [cmd/orchestrator](../cmd/orchestrator/main.go), [orchestrator.go](../services/orchestrator.go) | Serves the REST API, monitors capacity, decides when to grow the pool |
| Node agent | [cmd/node_agent](../cmd/node_agent/main.go), [storage_engine.go](../services/storage_engine.go) | Owns the volume group, creates disks, allocates volumes |
| gRPC contract | [storage.proto](../grpc/storage.proto) | `CreateVolume` adds a disk; `CreateLogicalVolume` allocates; `GetStats` reports capacity |
| Redis | | Numbers node agents with an atomic `INCR` |
| Metadata store | [internal/store](../internal/store/store.go) | SQLite tables for nodes and volumes. Tested, but **not connected yet** |

`CreateVolume` is named confusingly: it adds a *physical* disk to the pool.

## Allocating a volume

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Orchestrator
    participant N as Node agent
    C->>O: POST /api/volumes
    O->>N: CreateLogicalVolume
    alt Enough free space
        N-->>O: Path
        O-->>C: 201 Created
    else Pool is full
        N-->>O: ResourceExhausted
        O->>N: GetStats
        O->>N: CreateVolume (adds a disk)
        alt Within the 20 GB limit
            N-->>O: Disk added
            O->>N: CreateLogicalVolume (retry once)
            N-->>O: Path
            O-->>C: 201 Created
        else Over the limit
            N-->>O: Rejected
            O-->>C: 507 Insufficient Storage
        end
    end
```

## Growing the pool

There are two triggers:

- **Monitor:** every 5 seconds, the orchestrator checks the pool. At 20% free or less, it adds a 2 GB disk. An empty pool also gets one.
- **On demand:** when a request doesn't fit, the pool grows by the shortfall, rounded up to a multiple of 2 GB.

The monitor isn't enough by itself. A 2 GB pool with 0.5 GB free is at 25%, above the threshold, yet it can't serve a 1 GB request. Without on-demand growth, that request would fail every time.

## API

`POST /api/volumes`

```json
{"volume_id": "vol-1", "volume_name": "db", "size_gb": 1.7}
```

| Status | Meaning |
|---|---|
| 201 | Volume allocated |
| 400 | Invalid JSON, ID or size |
| 405 | Method other than POST |
| 409 | Volume ID already exists |
| 503 | Node agent unreachable |
| 504 | Node agent took longer than 3 seconds |
| 507 | Request would push the pool past its limit |

## Configuration

| Variable | Used by | Default |
|---|---|---|
| `REDIS_ADDR` | Node agent | `localhost:6379` |
| `NODE_ADDR` | Orchestrator | `localhost:50051` |
| `HTTP_ADDR` | Orchestrator | `:8080` |

## Design decisions

- **The node has the final say on capacity.** It checks and reserves space under one lock, so concurrent requests can't over-allocate the pool. The orchestrator doesn't check first, because its answer could be out of date by the time the node acts.
- **Expansion is serialised.** The monitor and requests share a lock around "check capacity, then expand", so several requests hitting the same shortage don't each add a disk.
- **The pool has a hard limit.** Sparse files can promise more space than the host has, so growth stops at 20 GB.
- **Errors are gRPC status codes.** The orchestrator can tell a full pool, which is worth expanding, from a duplicate ID or bad size, which isn't.

## Limitations

- **No real block devices.** Volumes can't be formatted, mounted or written to.
- **State is lost on restart.** The volume group is in memory. A restarted agent also gets a new node number, leaving its old image files unused.
- **One storage node.** The orchestrator connects to a single agent.
- **Volumes can't be listed, resized or deleted** through the API.
- **No authentication or encryption** on the REST or gRPC endpoints.

## Next steps

1. Connect the SQLite store and give nodes a stable identity, so state survives a restart.
2. Add an LVM driver for Linux that runs `losetup`, `pvcreate`, `vgextend` and `lvcreate`, keeping the simulated one for tests.
3. Support several nodes, each with its own volume group, with the orchestrator choosing where each volume goes.
