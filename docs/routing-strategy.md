# Routing strategy

## Problem

High-volume transaction history needs fast lookups by merchant outlet or consumer account, with monthly retention and hundreds of millions of documents per day at scale.

## Index layout

- **Monthly indices**: `orders-YYYY-MM` for ILM, snapshots, and tiering
- **Fixed shard count** per monthly index (e.g. 100 primaries)
- **Routing key** chosen by document type:

| Document type | Share | Routing key | Example query |
|---------------|-------|-------------|---------------|
| Merchant order | ~80% | `merchant_id` | Employee views one outlet |
| User-only order | ~20% | `user_id` | Consumer P2P / top-up (`merchant_id` null) |

## Why routing matters

Without routing, every query hits all shards in the index. With routing:

```
GET /orders-2026-01/_search?routing=M123
```

Elasticsearch targets the single shard where `hash(M123) % num_shards` lands — **O(1) shards** for the common case.

Multi-outlet owners pass multiple routing keys:

```
GET /orders-2026-*/_search?routing=M1,M2,M3,M4,M5
```

Shards are queried **in parallel**; coordination overhead is typically single-digit milliseconds.

## Consumer "all orders"

Queries without routing hit all shards (~100). Acceptable for rare full-history views if P99 stays under ~100ms at target scale.

## Field indexing

Only fields used in filters and sorts are indexed (~9 fields). Heavy metadata and nested payment blobs are **stored but not indexed**, reducing index size ~40% vs full-document indexing.

## Cross-month queries

Alias or wildcard across `orders-2026-*` with routing still limits fan-out to the same shard numbers per month — routing key is stable across monthly indices when shard count is fixed.
