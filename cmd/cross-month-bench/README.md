# cross-month-bench

Benchmark Elasticsearch **routing**, **cross-month queries**, and **concurrent load** for time-series transaction data.

## Usage

```bash
go build -o cross-month-bench .

./cross-month-bench \
  --es-url=http://localhost:9200 \
  --action=all \
  --size-gb=1 \
  --shards=5 \
  --months=1 \
  --merchants=1000 \
  --runs=100
```

## Actions

| Action | Description |
|--------|-------------|
| `setup` | Create monthly indices and mappings |
| `generate` | Bulk-index synthetic documents |
| `benchmark` | Run query suites and write markdown reports |
| `cleanup` | Delete test indices |
| `all` | Full pipeline |

## Benchmark sections (`--test`)

`routing`, `multi-shard`, `all-shard`, `filters`, `aggregations`, `cross-month`, `concurrent`, or `all`

## Key flags

| Flag | Default | Description |
|------|---------|-------------|
| `--size-gb` | 600 | Total data volume across months |
| `--shards` | 100 | Primary shards per monthly index |
| `--months` | 3 | Number of monthly indices |
| `--merchants` | 50000 | Unique merchant IDs |
| `--users` | 500000 | Unique consumer IDs |
| `--runs` | 100 | Iterations per benchmark |
| `--concurrency` | 100 | Parallel queries (concurrent test) |

Reports are written to `reports/` in the working directory.

## Routing model

- **Merchant orders (~80%)**: routed by `merchant_id`
- **User-only orders (~20%)**: routed by `user_id` (`merchant_id` is null)

See [docs/routing-strategy.md](../../docs/routing-strategy.md) for design rationale.
