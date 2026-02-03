# Cassandra Weather Ingestion Service (gRPC + Spark)

This repository demonstrates an end-to-end pipeline for ingesting weather observations into an **Apache Cassandra** cluster via a **gRPC** API, plus a small query interface for retrieving station metadata and simple summary statistics.

The core idea mirrors how a system like NOAA might collect readings from many stations: sensors upload daily observations, the backend stores them in Cassandra, and clients can query station information and max-temperature stats.

---

## What’s included

- **gRPC server (`server.py`)**  
  Exposes RPCs to:
  - return the Cassandra schema for the stations table
  - fetch a station’s name by station ID
  - record daily `tmin`/`tmax` values per station and date
  - query the maximum `tmax` ever observed for a station

- **Cassandra schema (`weather` keyspace + `stations` table)**  
  Uses:
  - **partition key**: `id` (station ID)
  - **clustering key**: `date` (ascending)
  - **static column**: `name` (one per station)
  - **UDT**: `station_record` holding `tmin` and `tmax`

- **Spark preprocessing**  
  A local Spark session parses a NOAA-style station metadata file and inserts rows for Wisconsin stations into Cassandra.

- **Client scripts (`src/Client*.py`)**  
  Example clients that call each RPC (useful for manual testing).

---

## Data model

### Keyspace and types

- Keyspace: `weather` with replication factor **3**
- UDT: `weather.station_record`
  - `tmin` (int)
  - `tmax` (int)

### Stations table

Columns:
- `id` (text) — **partition key**
- `date` (date) — **clustering key**, ascending
- `name` (text) — **static** (one name per station ID)
- `record` (`weather.station_record`) — per-day values

This structure supports fast reads by station ID, ordered by date, while allowing efficient appends of new daily observations.

---

## Fault tolerance & consistency behavior

This service is designed with a practical tradeoff:

- **Writes** should stay available whenever possible (sensor uploads should not be blocked).
- **Reads** prefer stronger consistency when the cluster is healthy, and fall back to a more available mode when replicas are down.

### Writes (`RecordTemps`)
- Uses a prepared INSERT with **ConsistencyLevel.ONE** (`W = 1`) to maximize write availability.
- If Cassandra is unavailable (e.g., `Unavailable` or `NoHostAvailable`), the server returns `error="unavailable"`.

### Reads (`StationMax`)
Implements two prepared SELECT statements:

1. **Strong read profile**  
   Choose `R` such that **R + W > RF** (with `RF = 3` and `W = 1`, a typical choice is `R = 3` or `R = 2` depending on your consistency goal).  
   The goal is to reduce the chance of returning a max value that is older than recently written data.

2. **Available read profile**  
   Uses **ConsistencyLevel.ONE** (`R = 1`) to return a result even if some replicas are down, at the cost of potentially reading stale data.

Behavior:
- Try strong profile first.
- If that fails due to cluster availability, automatically retry with the available profile.
- If both fail, return `error="unavailable"`.
- If a fallback occurs, return something like `error="fallback_to_available"` so callers know the read may be less consistent.

---

## Repository layout

```text
.
├── Dockerfile
├── docker-compose.yml
├── cassandra.sh
└── src
    ├── server.py
    ├── requirements.txt
    ├── station.proto
    ├── ClientStationSchema.py
    ├── ClientStationName.py
    ├── ClientRecordTemps.py
    ├── ClientStationMax.py
    ├── ghcnd-stations.txt
    └── weather.parquet
```

> Some repositories may also include generated gRPC stubs (`station_pb2.py`, `station_pb2_grpc.py`) after running protoc.

---

## Running locally (Docker Compose)

### 1) Build & start the Cassandra cluster

```bash
docker build . -t p6
export PROJECT=p6
docker compose up -d
```

The compose setup starts a 3-node Cassandra cluster:
- `p6-db-1`
- `p6-db-2`
- `p6-db-3`

### 2) Wait for Cassandra to be ready

```bash
docker exec p6-db-1 nodetool status
```

You should see all nodes listed as `UN` (Up/Normal) before proceeding.

---

## Generate the gRPC Python stubs

From the `p6-db-1` container:

```bash
docker exec -w /src p6-db-1 sh -c "python3 -m grpc_tools.protoc -I=. --python_out=. --grpc_python_out=. station.proto"
```

This generates:
- `station_pb2.py`
- `station_pb2_grpc.py`

---

## Start the server

```bash
docker exec -it -w /src p6-db-1 python3 -u server.py
```

---

## Try the example clients

In a second terminal:

```bash
docker exec -w /src p6-db-1 python3 ClientStationSchema.py
docker exec -w /src p6-db-1 python3 ClientStationName.py USW00014837
docker exec -w /src p6-db-1 python3 ClientRecordTemps.py
docker exec -w /src p6-db-1 python3 ClientStationMax.py USR0000WDDG
```

### Notes on temperature units
For the sample dataset used here, `tmin` and `tmax` are stored in **tenths of degrees Celsius** (e.g., `344` means **34.4°C**).

---

## Simulating failure & verifying fallback

You can test the behavior when one node goes down:

1. Confirm reads work while healthy:
   ```bash
   docker exec -w /src p6-db-1 python3 ClientStationMax.py USR0000WDDG
   ```

2. Stop one Cassandra node:
   ```bash
   docker kill p6-db-2
   ```

3. Verify status:
   ```bash
   docker exec p6-db-1 nodetool status
   ```

4. Writes should still succeed (W=1):
   ```bash
   docker exec -w /src p6-db-1 python3 ClientRecordTemps.py
   ```

5. Reads should fall back if strong profile fails:
   ```bash
   docker exec -w /src p6-db-1 python3 ClientStationMax.py USR0000WDDG
   ```
   If fallback occurs, the client output should indicate it (e.g., `fallback_to_available`).

---

## Implementation notes

- Use **prepared statements** for inserts and max queries; prepare them once during server startup and reuse them for each request.
- When connecting to Cassandra, do not assume container name prefixes are fixed—use the `PROJECT` environment variable to construct hostnames (e.g., `${PROJECT}-db-1`, `${PROJECT}-db-2`, `${PROJECT}-db-3`) so the setup is portable.
- Spark is run in **local mode**, so normal local file paths (inside the container) are sufficient.

---