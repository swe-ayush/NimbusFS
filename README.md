# NimbusFS

[![CI](https://github.com/swe-ayush/NimbusFS/actions/workflows/ci.yml/badge.svg)](https://github.com/swe-ayush/NimbusFS/actions/workflows/ci.yml)

LVM-inspired storage pool simulator in Go that grows itself: REST, gRPC and SQLite.

Disks are pooled into a volume group, and users request logical volumes from it over a REST API. When space runs low, the orchestrator adds another disk to the pool automatically.

**This is a simulation.** The API, gRPC services, allocation and automatic growth are working code. The storage underneath is simulated: disks are image files, and no real block devices are created.

![NimbusFS side by side with the system it simulates](docs/simulation-vs-real.svg)

## Run it

With Docker:

```bash
docker compose up --build
```

If port 8080 is taken, set `NIMBUS_PORT` to another one.

Without Docker, you need Go 1.26+ and Redis on `localhost:6379`. Run each command in its own terminal:

```bash
go run ./cmd/node_agent
go run ./cmd/orchestrator
```

On Windows, the image files take up their full size on disk (up to 20 GB in total). On most Linux filesystems they are sparse and take almost none.

## Try it

The pool starts at 2 GB. Request most of it:

```bash
curl -X POST localhost:8080/api/volumes \
  -d '{"volume_id":"vol-1","volume_name":"db","size_gb":1.7}'
```

Within 5 seconds, the orchestrator notices and grows the pool:

```
[POOL UPDATE] Node: node_01 | Total: 2.00 GB | Free: 0.30 GB (15.00% free)
[🚨 THRESHOLD BREACHED] Pool node_01 running low! Initiating auto-provisioning...
[EXPANSION SUCCESS] Pool scaled up by 2.00 GB. Disk: storage_devices/chunk_auto_1798394571554022500.img
```

Now request more than the pool has free. It grows to fit before allocating:

```bash
curl -X POST localhost:8080/api/volumes \
  -d '{"volume_id":"vol-2","volume_name":"media","size_gb":5}'
```

List the volumes, or delete one to free its space:

```bash
curl localhost:8080/api/volumes
curl -X DELETE localhost:8080/api/volumes/vol-1
```

The pool stops growing at 20 GB. A request that would need more gets `507 Insufficient Storage`.

Volumes and disks survive a restart. To start over with an empty pool, stop everything, then run `docker compose down -v`, or delete the `storage_devices` folder if you aren't using Docker.

## Test it

```bash
go test ./...
```

## Learn more

[docs/DESIGN.md](docs/DESIGN.md) covers the architecture, request flow, API, design decisions and limitations.
