# NimbusFS technical design

## What it simulates

NimbusFS models how a cloud block storage service hands out volumes. The closest real system is [OpenStack Cinder](https://docs.openstack.org/cinder/latest/) with its LVM driver: an API accepts volume requests, and a service on the storage node carves them out of an LVM volume group.

![NimbusFS side by side with the system it simulates](simulation-vs-real.svg)

| LVM step | In NimbusFS | Real or simulated |
|---|---|---|
| `pvcreate` | Creates an image file of the disk's size | The file is real, but it is never initialised as a physical volume |
| `vgcreate`, `vgextend` | Adds the disk to a volume group that NimbusFS tracks itself | Simulated |
| `lvcreate` | Reserves capacity and returns a path | Simulated; nothing exists at the path |
| Adding a disk when space is low | The orchestrator does it automatically | Working logic, simulated disk |

## Components

| Component | Code | Responsibility |
|---|---|---|
| Orchestrator | [cmd/orchestrator](../cmd/orchestrator/main.go), [orchestrator.go](../services/orchestrator.go) | Serves the REST API, monitors capacity, decides when to grow the pool |
| Node agent | [cmd/node_agent](../cmd/node_agent/main.go), [storage_engine.go](../services/storage_engine.go) | Owns the volume group: creates disks, and allocates, lists and deletes volumes |
| gRPC contract | [storage.proto](../grpc/storage.proto) | `CreateVolume` adds a disk; `CreateLogicalVolume`, `ListLogicalVolumes` and `DeleteLogicalVolume` manage volumes; `GetStats` reports capacity |
| Redis | | Numbers each node agent on its first start, with an atomic `INCR` |
| Metadata store | [internal/store](../internal/store/store.go) | SQLite database in which the node agent saves its volumes. The node and idempotency tables are for multi-node support and **aren't used yet** |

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
            O->>N: CreateLogicalVolume (retry)
            N-->>O: Path
            O-->>C: 201 Created
        else Over the limit
            N-->>O: Rejected
            O-->>C: 507 Insufficient Storage
        end
    end
```

If another request takes the new space first, the orchestrator grows the pool and tries again. It stops when the volume fits, the pool reaches its limit, or the request passes 3 seconds.

## Surviving a restart

The node agent keeps everything it needs in `storage_devices/`:

| File | Restores |
|---|---|
| `node_id` | The node's identity, so Redis is only needed on the first start |
| `*.img` | The disks: the agent scans for them, much as LVM scans for physical volumes |
| `nimbusfs.db` | The volumes, each saved before the client is told it succeeded |

If the volumes need more space than the disks hold, for example because an image was deleted, the agent refuses to start.

## Growing the pool

There are two triggers:

- **Monitor:** every 5 seconds, the orchestrator checks the pool. At 20% free or less, it adds a 2 GB disk. An empty pool also gets one.
- **On demand:** when a request doesn't fit, the pool grows by the shortfall, rounded up to a multiple of 2 GB.

The monitor isn't enough by itself. A 2 GB pool with 0.5 GB free is at 25%, above the threshold, yet it can't serve a 1 GB request. Without on-demand growth, that request would fail every time.

## API

| Request | Does | Success |
|---|---|---|
| `POST /api/volumes` | Allocates a volume | 201 |
| `GET /api/volumes` | Lists all volumes | 200 |
| `DELETE /api/volumes/{id}` | Deletes a volume and frees its space | 204 |

The body for `POST`; IDs and names must both be unique, and an empty name defaults to the ID:

```json
{"volume_id": "vol-1", "volume_name": "db", "size_gb": 1.7}
```

| Error | Meaning |
|---|---|
| 400 | Invalid JSON, ID or size |
| 404 | No volume with that ID |
| 405 | Method not supported |
| 409 | Volume ID or name already exists |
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
- **Expansion is serialised.** The monitor and requests share a lock around "check capacity, then expand", so a request that finds enough space already added doesn't add another disk.
- **Sizes are whole bytes inside the node.** Adding and removing fractional GB would slowly drift; bytes stay exact.
- **The pool has a hard limit.** Sparse files can promise more space than the host has, so growth stops at 20 GB.
- **Errors are gRPC status codes.** The orchestrator can tell a full pool, which is worth expanding, from a duplicate ID or bad size, which isn't.

## Limitations

- **No real block devices.** Volumes can't be formatted, mounted or written to.
- **One storage node.** The orchestrator connects to a single agent.
- **Volumes can't be resized**, and the pool never shrinks after volumes are deleted.
- **No authentication or encryption** on the REST or gRPC endpoints.

## Next steps

1. Add an LVM driver for Linux that runs `losetup`, `pvcreate`, `vgextend` and `lvcreate`, keeping the simulated one for tests.
2. Support several nodes, each with its own volume group, with the orchestrator choosing where each volume goes.
