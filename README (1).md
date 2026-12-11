# Real-Time Inventory Sync Across Sales Channels

> An event-driven data engineering and distributed systems design for consistent omnichannel inventory, safe checkout reservations, and operational analytics.

**Status:** Architecture case study — proposed design, not a deployed or load-tested system. All scale and latency figures are requirements or planning assumptions, not measured results. This is an independent educational design, not the internal architecture of Amazon, Walmart, or Shopify.

## Contents

- [Problem statement](#problem-statement)
- [Requirements](#requirements)
- [System architecture](#system-architecture)
- [Technology stack](#technology-stack)
- [Inventory model and invariants](#inventory-model-and-invariants)
- [Checkout and concurrency control](#checkout-and-concurrency-control)
- [Event ingestion and synchronization](#event-ingestion-and-synchronization)
- [Reservation expiry and payment](#reservation-expiry-and-payment)
- [Offline POS and fulfillment](#offline-pos-and-fulfillment)
- [Returns, damages and reconciliation](#returns-damages-and-reconciliation)
- [Data contracts and storage](#data-contracts-and-storage)
- [Analytics and forecasting](#analytics-and-forecasting)
- [Capacity planning](#capacity-planning)
- [Reliability and recovery](#reliability-and-recovery)
- [Monitoring, security and testing](#monitoring-security-and-testing)
- [Trade-offs](#trade-offs)
- [Implementation roadmap](#implementation-roadmap)
- [References](#references)

## Problem statement

A retailer sells the same products through a website, mobile app, Amazon Marketplace, Shopify Plus, and 500+ physical stores. When only three units remain, four customers may simultaneously see the same stock count and attempt checkout. Independent channel databases, delayed POS uploads, and stale caches can cause the fourth order to be accepted even though no stock remains.

The system must distinguish what customers *see* from what the retailer can safely *promise*. Availability displays are eventually consistent; authorization to reserve or sell inventory must be an atomic operation against a single authoritative inventory owner. Batch data, return inspections, warehouse receipts, and physical-count adjustments must feed that same ownership boundary.

## Requirements

| Requirement | Design target |
|---|---|
| Product catalog | 10M+ SKUs |
| Physical stores | 500+ |
| Online channels | 5+; diagram illustrates representative integrations |
| Peak concurrency | 100K+ simultaneous checkout sessions |
| Oversell rate | Below 0.01% of accepted orders |
| Online availability propagation | Within 5 seconds under normal connected operation |
| POS synchronization | Within 5 minutes when connected; hourly batches are reconciliation/backfill only |
| Reservation duration | 15 minutes |
| Reservation API latency | Proposed p95 below 100 ms, subject to load testing |
| Availability | Proposed 99.99% monthly service availability; no unconditional uptime guarantee |

Functional requirements: reserve, confirm, release, query, receive restocks, process inspected returns, damage write-offs, reconcile physical counts, select fulfillment locations, synchronize channels, and produce analytics. The checkout invariant takes priority over accepting orders during a partition or unknown stock condition.

## System architecture

### Supplied reference architecture

![Real-Time Inventory Sync Across Sales Channels — supplied reference](assets/architecture.png)

The reference diagram shows the sales channels, gateway, inventory engine, Redis, Kafka, Flink, WebSocket broadcaster, channel synchronization, DynamoDB, S3, Snowflake, Looker, Airflow, and monitoring. It is supplied as a reference; the refined design below explicitly adds a durable transactional outbox, inventory ownership, and an expiry worker. Check publication rights before publicly distributing the supplied image; the original Mermaid diagram below can be used independently.

### Refined architecture

```mermaid
flowchart TD
    Online[Website / Mobile / Marketplace / Shopify] --> GW[API Gateway]
    POS[Store POS] -->|Connected requests or quota sales| GW
    GW --> API[Inventory Service - ECS]
    WMS[Warehouse API / Returns workflow] --> Commands[Validated stock commands]
    Batch[POS files / physical counts] --> RawFiles[S3 landing]
    RawFiles --> Reconcile[Lambda / Airflow reconciliation]
    Reconcile --> Commands
    Commands --> API
    Expire[Durable expiry worker] --> API
    API -->|Atomic conditional transaction| DB[(DynamoDB stock / reservations / event ledger)]
    DB -->|Committed outbox via CDC and recovery scan| Relay[Outbox relay]
    Relay --> K[Kafka inventory-events]
    K --> F[Apache Flink projections]
    F --> Cache[(Redis availability view)]
    GW -->|Browse requests| Query[Availability read API]
    Query --> Cache
    Query -->|Cache miss| DB
    F --> Push[WebSocket broadcaster]
    Push --> Online
    F --> Sync[Channel sync service]
    Sync -->|Versioned updates| POS
    Sync -->|Partner APIs| Online
    K --> Archive[(S3 event archive)]
    K --> Connect[Kafka Connect]
    Connect --> SF[(Snowflake)]
    SF --> DBT[dbt models]
    DBT --> BI[Looker dashboards]
    Archive --> Spark[Spark / EMR forecasting features]
    Spark --> ML[SageMaker model and buffer recommendations]
    ML -->|Approved policy changes| API
```

Solid arrows represent data or request flow. The inventory service owns all changes to authoritative stock. Flink computes downstream views and does not authorize sales. Redis is disposable and reconstructible. The warehouse is not on the checkout path. Monitoring (Grafana, Prometheus, CloudWatch) observes each layer; Airflow schedules batch jobs and does not orchestrate each checkout.

### End-to-end flow

1. A customer begins checkout and requests a reservation through the gateway.
2. Inventory service resolves a fulfillment location and performs an atomic DynamoDB transaction.
3. The transaction commits inventory counters, reservation, idempotency record, and immutable event/outbox entry together.
4. A relay publishes committed events to Kafka, keyed by SKU and stock location (or explicit allocation bucket).
5. Flink updates Redis projections and emits versioned availability updates to channel workers.
6. WebSocket clients receive updates; marketplace and store integrations use supported API or delta-sync mechanisms.
7. Kafka events are archived to S3 and independently delivered to Snowflake for analytics and forecasting.

## Technology stack

| Component | Technology | Responsibility |
|---|---|---|
| Entry | API Gateway, CloudFront | Authentication, throttling, cacheable browse responses |
| Command service | ECS Fargate | Reservation, sale, stock mutation, routing |
| Transactional source of truth | DynamoDB | Atomic counters, reservations, immutable ledger, idempotency |
| Change capture | DynamoDB Streams + durable outbox relay | Publish committed events and recover missed publications |
| Event backbone | Apache Kafka (e.g. Amazon MSK) | Durable asynchronous distribution and replay |
| Stream processing | Apache Flink | Versioned projections, aggregation, event validation |
| Cache | Redis / ElastiCache | Low-latency display availability |
| Expiration | Durable deadline index and workers | Conditional release of expired reservations |
| Channel serving | WebSocket broadcaster, partner API workers | Push and synchronize availability |
| Batch ingestion | S3, Lambda, Airflow | POS files, checks, reconciliation |
| Returns | AWS Step Functions | Inspection workflow and approved stock commands |
| Archive | Amazon S3 | Replayable historical events |
| Analytics | Kafka Connect, Snowflake, dbt | Analytical tables and metrics |
| Forecasting | Spark / EMR, SageMaker | Features and demand forecast experiments |
| BI | Looker | Stock levels, stockout and discrepancy dashboards |
| Observability | Grafana, Prometheus, CloudWatch | SLOs, operational alarms |

The supplied walkthrough also mentions Tableau. This design uses Looker to match the diagram; Tableau is a valid alternative. The extra AWS services and batch processing tools are design options, not implementation claims.

## Inventory model and invariants

Inventory is tracked per `sku_id + location_id`, not merely globally per SKU. Each location owns separate stock and, when necessary, preallocated channel quotas.

For a location:

```text
sellable_on_hand = units eligible to sell, including units currently held
reserved         = active checkout holds
available_to_promise (ATP) = sellable_on_hand - reserved
```

`ATP >= 0`, `reserved >= 0`, and `reserved <= sellable_on_hand` must hold for normal stock mutations. Quarantined returns, damaged items, and stock committed to other channels are not available for a new online reservation. Confirmed units leave this sellable pool even if physically still awaiting dispatch; a separate physical-stock or allocated-to-order ledger tracks them until shipment. Safety buffers and delegated POS quotas further reduce the online pool; they are never counted twice.

| Operation | Sellable on hand | Reserved | ATP |
|---|---:|---:|---:|
| Initial | 3 | 0 | 3 |
| Reserve 1 | 3 | 1 | 2 |
| Reserve 2 (two additional one-unit requests) | 3 | 3 | 0 |
| Fourth request for 1 (rejected) | 3 | 3 | 0 |
| Confirm first reservation | 2 | 2 | 0 |
| Release both remaining reservations | 2 | 0 | 2 |
| Approved return +1 | 3 | 0 | 3 |

Each committed event carries a monotonically increasing `stock_version` within its inventory aggregate. A durable current-state snapshot is maintained in the same transaction as the event ledger; replay is for recovery/audit, not every checkout. Physical discrepancies that exceed free inventory are recorded and investigated rather than forcing invalid counters.

## Checkout and concurrency control

### Why cache-only checks fail

Two clients read `available=1` from Redis before either writes. Both believe they can buy. Even a very fresh cache is not proof that a unit can be reserved. A conditional atomic mutation must enforce the invariant on the database write path.

### Atomic reservation transaction

Use an explicit `available_to_promise` attribute for DynamoDB conditions rather than arithmetic between attributes in a condition expression. The command service computes an expected version and supplies a positive requested quantity. A transaction includes:

- Update stock: condition `available_to_promise >= :qty AND stock_version = :expected`; decrement ATP, increment reserved, increment version.
- Put reservation: condition that `reservation_id` is absent; store quantity, status `HELD`, and `expires_at`.
- Put durable idempotency record: condition that `command_id` is absent; record request fingerprint and result.
- Put immutable event/outbox record: condition that the event ID is absent; include resulting version and payload.

All four items commit or none commit. If a response is lost, the same command ID and fingerprint return the original outcome. A mismatched fingerprint is rejected. Conflicts can be retried with bounded jitter after reading fresh state, provided stock remains; a true stockout is not retried. Never return a reservation token before the transaction succeeds.

```mermaid
sequenceDiagram
    participant A as Website checkout
    participant B as Mobile checkout
    participant I as Inventory API
    participant D as DynamoDB
    Note over D: ATP = 1
    par Concurrent requests
        A->>I: Reserve 1 (command A)
        B->>I: Reserve 1 (command B)
    end
    I->>D: Conditional transaction A
    D-->>I: Commit; ATP = 0
    I-->>A: Reservation HELD
    I->>D: Conditional transaction B
    D-->>I: Condition fails
    I-->>B: Stock unavailable
```

The diagram illustrates one possible interleaving; either request may win. For baskets spanning locations, use an all-or-nothing transaction when all affected items are in one supported regional transaction boundary. Otherwise use a saga with compensating releases and do not confirm the order until all necessary holds are secured.

### Flash sales: 10,000 buyers, 100 units

Prewarm capacity, use an admission queue, rate-limit by SKU and customer, and return fast stockout responses when authorized capacity is exhausted. An allocation service can split the 100 units into bounded buckets (for example, 10 buckets of 10). Each bucket independently enforces its own ATP, and the sum of bucket rights cannot exceed 100. Rebalancing transfers rights atomically or through a fenced transfer protocol; never clone the full quantity to each shard. This reduces hot-key contention at the cost of routing and temporary stranded inventory. The design can admit at most 100 one-unit holds before releases or restocks, assuming accurate initial stock and all channels obey the ownership boundary.

## Event ingestion and synchronization

### Input paths

| Source | Pattern | Authoritative effect |
|---|---|---|
| Website and mobile | Synchronous command API | Reserve / confirm / release atomically |
| Marketplace and Shopify | APIs, webhooks, delegated channel stock where needed | Idempotent commands or consumption of assigned quota |
| Connected POS | API or frequent delta uploads | Commit sale or consume delegated stock |
| Offline POS | Local durable queue and quota ledger | Sell only from exclusive allocated units, upload on reconnect |
| Warehouse | Signed API / webhook | Validated receipt, damage, transfer commands |
| Returns | Workflow events | Inspection-approved stock mutation only |
| Physical counts | S3 batch files | Reconciled, version-checked adjustments |

For a five-minute POS target, use immediate connected updates or small delta batches (e.g., every 1–2 minutes). Hourly CSVs remain useful for reconciliation, not five-minute synchronization. Offline lag is unavoidable and must be monitored separately. External marketplace propagation depends on partner rate limits, availability and API contracts; do not promise a five-second SLA unless measured and supported.

### Durable event publication

The stock transaction includes its event ledger/outbox entry; DynamoDB Streams triggers a relay that publishes the entry to Kafka. A durable outbox scanner retries unpublished entries if the trigger is missed or the stream retention window is exceeded. Mark publication only after broker acknowledgement. If the relay crashes between publication and marking, duplicates can occur and must be harmless. Do not delete unacknowledged events or rely on process memory. Keep the ledger immutable (delivery metadata in a separate record) and archive it according to retention policy.

### Ordering and idempotency

Kafka partitions by stock aggregate key. Partition order is publication order, not necessarily database commit order or physical event time. Relay ordering is best effort; Flink uses aggregate version and event ID. Apply a versioned full-state snapshot only if its version exceeds the stored one; for deltas, require a contiguous version and repair gaps from the authoritative snapshot or ledger. Deduplicate downstream events and use the same identifiers during replay. Route malformed messages to a quarantine topic with schema error and original reference. Use checkpoints, durable offsets, retry queues and reconciliation. External writes require their own idempotency; Kafka/Flink do not by themselves guarantee end-to-end exactly-once effects.

### Channel updates

Flink produces versioned ATP projections. Redis accepts a snapshot only if newer than the stored version. WebSocket messages contain version numbers; reconnecting clients fetch a fresh snapshot before resuming. Partner workers coalesce multiple updates for one SKU/location, apply rate limits and retry with backoff. Serialize per-channel/key publication if a partner does not support conditional versions, and periodically reconcile its actual stock. A stale browse view never authorizes a sale.

## Reservation expiry and payment

```mermaid
stateDiagram-v2
    [*] --> HELD: atomic reserve
    HELD --> CONFIRMED: payment authorized and before deadline
    HELD --> RELEASED: cancellation
    HELD --> EXPIRED: deadline reached
    CONFIRMED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

Reservations store a durable `expires_at` timestamp and status. Expiry workers query sharded deadline-index buckets and conditionally release overdue `HELD` records. Confirmation requires `HELD` and a trusted server time before expiry. Release and expiry require the held state; only one competing terminal transition can win. Both update counters and emit an event atomically. Redis TTL may remove a cache copy, but is not the mechanism that restores stock. DynamoDB TTL is used only to clean terminal records after the audit/idempotency retention period. A sweep reconciles missed or delayed deadlines. If payment succeeds after expiry, void the authorization or refund and inform the customer; never silently create an unreserved order. Payment provider calls and order creation use stable idempotency keys and a saga/outbox.

## Offline POS and fulfillment

### Exclusive allocations instead of shared offline promises

Example: 10 sellable units at a store, of which 3 are exclusively allocated to its offline POS and 7 to central online checkout. Online cannot consume the 3 units while the delegation is active. The POS can sell only its remaining locally durable quota, even without connectivity. Each sale has a device identifier, sequence number, and stable transaction ID. On reconnect, central reconciliation consumes the delegated units exactly once and acknowledges the uploaded sequence. Revoking or reallocating quota requires acknowledged revocation or another safe ownership-transfer protocol; do not assume an offline device stopped selling when a clock timer expires.

Safety stock can reduce exposure to unmodeled losses and demand uncertainty, but statistical buffers alone cannot prevent overselling. If a channel cannot reserve centrally or enforce exclusive allocation, absolute prevention is not possible for shared stock. Limit exposure, publish conservative quantities, and reconcile. When its allocation is exhausted, offline POS fails closed for shared inventory or uses separately owned stock.

### Multi-warehouse allocation

Select candidate fulfillment locations using destination, available stock, shipping SLA, cost and capacity. Attempt the reservation in the selected location, then try an alternative on a genuine stockout. Never promise from the sum of stale cache counts. For a stock transfer, remove units from source availability, track `IN_TRANSIT`, and add them to the destination only on confirmed receipt. Each aggregate has a single regional write owner. Eventually consistent Global Tables may replicate read views, but active-active writes against the same stock are unsafe in this design; regional failover requires fencing the prior writer and reconciling outstanding committed state. During uncertain ownership, reject new reservations rather than risk double allocation.

## Returns, damages and reconciliation

Returns move through `INITIATED -> RECEIVED -> INSPECTED -> APPROVED / REJECTED`. A received return goes to quarantine; a refund is not proof that the item is sellable. An inspection approval emits a unique command to move the accepted quantity into sellable stock. Duplicate approvals must not increase stock twice. Rejected items stay in non-sellable inventory or enter disposal workflows.

Damages reduce eligible inventory. If free ATP is insufficient to cover the write-off, record the physical deficit, stop new promises for the affected pool and open an exception workflow to resolve held/confirmed orders. Do not silently erase reservations or generate negative sellable quantities.

Physical-count reconciliation compares the physical count at a defined cutoff with ledger-derived physical inventory, including reserved, allocated, quarantined and in-transit categories where appropriate. Deduplicate count files, validate units and locations, account for movements after the cutoff and submit approved `ADJUSTMENT` commands using the latest version. Recount on conflicts and investigate large variances. Use scheduled cycle counts for high-risk items and periodic full counts; frequency depends on cost and shrinkage risk.

## Data contracts and storage

### Example committed event

See [inventory-event.json](examples/inventory-event.json). All identifiers are fictional. UTC timestamps distinguish event occurrence from ingestion and commit; version numbers determine authoritative state order.

```json
{
  "event_id": "evt-0001",
  "command_id": "cmd-0001",
  "event_type": "RESERVED",
  "schema_version": 1,
  "sku_id": "SKU-1042",
  "location_id": "WH-HYD-01",
  "channel": "WEB",
  "reservation_id": "res-0001",
  "quantity": 1,
  "stock_version": 42,
  "sellable_on_hand": 3,
  "reserved": 1,
  "available_to_promise": 2,
  "event_time": "2026-12-11T05:00:00Z",
  "ingested_at": "2026-12-11T05:00:00.050Z",
  "committed_at": "2026-12-11T05:00:00.080Z",
  "expires_at": "2026-12-11T05:15:00Z"
}
```

### Operational data model

| Logical entity | Primary key | Important attributes |
|---|---|---|
| Inventory | `SKU#location#pool` | sellable_on_hand, reserved, ATP, stock_version |
| Reservation | reservation_id | aggregate key, quantity, status, expires_at, order_id |
| Deadline index | time_bucket#shard / expires_at#reservation_id | HELD reservations due for release |
| Event ledger | aggregate key / stock_version | event_id, immutable payload, command_id |
| Idempotency | command_id | fingerprint, committed result |
| Outbox delivery | event_id | publication status, retry metadata |
| POS allocation | allocation_id | owner device/store, granted units, consumed units, epoch |

Use a sharded outbox pending index or equivalent durable work index; avoid periodic full scans of the inventory table. Restrict event sizes, keep snapshots compact, and keep historical events separate from the hot stock item. Use point-in-time recovery and backups. Redis keys include location, allocation pool and version. Archive immutable events in S3 by ingestion date/hour, compact to Parquet for efficient batch processing, and retain event-time fields for correction and replay.

### Kafka topics

| Topic | Purpose | Key |
|---|---|---|
| inventory-commands | Asynchronous warehouse, POS and approved return commands | inventory aggregate |
| inventory-events | Committed inventory changes only | inventory aggregate |
| inventory-availability | Versioned availability projections | inventory aggregate |
| channel-sync-retry | Retry channel deliveries | channel + aggregate |
| inventory-dlq | Quarantined malformed or exhausted messages | original event ID |

These topic names are proposed. The synchronous reservation path does not wait on Kafka. The command-consumer adapter forwards asynchronous commands to the authoritative inventory service; it cannot directly change counters. Define retention and partition counts using measured ingress, recovery requirements and consumer parallelism. Protect access with TLS and topic ACLs.

## Analytics and forecasting

Kafka Connect loads committed events into Snowflake independently of checkout. Retain raw events, then use dbt to deduplicate by event ID, validate schema, normalize dimensions, and construct facts. Streaming dashboards can use Flink operational aggregates; Snowflake and Looker handle analytical workloads at their configured refresh cadence.

| Model | Grain / responsibility |
|---|---|
| dim_product | SKU and product hierarchy; history where needed |
| dim_location | warehouse or store |
| dim_channel | sales channel |
| fact_inventory_event | one committed event per event_id |
| fact_reservation | one reservation and final disposition |
| fact_inventory_snapshot | one stock aggregate at a defined snapshot time |
| fact_stock_discrepancy | one approved count discrepancy |

Do not sum inventory snapshots across time. Compute end-of-day stock from the last valid state at the cutoff. Correct late events by rebuilding affected partitions or merging by version. Count sales only on confirmation, and track returns separately from cancellations.

Example Snowflake KPI query (proposed table and column names):

```sql
SELECT channel,
       COUNT(*) AS total_reservations,
       COUNT_IF(status = 'CONFIRMED') AS confirmed_reservations,
       COUNT_IF(status = 'EXPIRED') AS expired_reservations,
       ROUND(100.0 * COUNT_IF(status = 'EXPIRED') /
             NULLIF(COUNT(*), 0), 2) AS expiry_pct
FROM fact_reservation
WHERE created_at >= DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY channel;
```

Track inventory turnover, stockout duration, sales velocity, reservation conversion, discrepancy quantity, return approval rate and channel freshness. Spark on EMR can generate historical demand features; SageMaker can train and evaluate forecasts and recommend safety buffers or reorder points. Evaluate against seasonal baselines with time-ordered validation and monitor forecast error by SKU/location. Forecasts are recommendations, not stock authorizations; no accuracy is claimed without evaluation.

## Capacity planning

The scenario specifies concurrent sessions, not requests per second. The following is an illustrative sizing model, not a benchmark:

| Assumption / calculation | Estimate |
|---|---:|
| Active checkout sessions | 100,000 |
| Mean session duration (assumed) | 120 seconds |
| Checkout starts per second in steady state | 833 |
| Stock mutations per checkout (assumed average) | 2 |
| Baseline mutation requests per second | 1,667 |
| 10x flash-sale planning multiplier | 16,670 mutations/s |
| Transactional items per successful mutation | 4 |
| Write units at 1 KiB per item, 2 units per transactional write | ~133,360 WCU/s at peak |
| One 1 KiB committed event per successful mutation | ~16.3 MiB/s at peak |
| If baseline continued all day, event count | ~144M events/day |
| Raw event storage at 1 KiB/event | ~147 GB/day (decimal), before compression and replication |

The estimates assume one inventory mutation per request and four transaction items no larger than 1 KiB. Actual usage depends on success rate, item sizes, index writes, read attempts, basket size, POS activity, retries and replication. Model browse read traffic separately. 10M SKUs multiplied by 500 stores gives a theoretical 5B SKU-store combinations; the actual table should contain only stocked combinations and relevant active records. Size based on measured sparsity. Use load tests, prewarming and per-key contention metrics rather than treating account-wide throughput as proof that a hot SKU can handle arbitrary load.

### Illustrative online freshness budget

| Stage | Budget |
|---|---:|
| Command handling and database commit | 100 ms |
| Outbox relay and Kafka publication | 900 ms |
| Flink projection | 1,000 ms |
| Channel dispatch and delivery | 2,500 ms |
| Margin | 500 ms |
| Total | 5,000 ms |

This is a planning allocation, not a measured end-to-end percentile. Measure commit-to-channel-ack and, where possible, actual visible freshness. Report separately by first-party and external channels. Third-party latency and offline POS are not fully controllable.

## Reliability and recovery

| Failure | Response |
|---|---|
| Inventory service unavailable | Multi-AZ service deployment; fail closed for new central reservations, allow clearly marked cached browse views |
| DynamoDB throttling | Bounded jittered retries, admission control, reject/return pending rather than fabricate a successful reservation |
| Kafka outage | Retain committed events in durable outbox; drain after recovery; track backlog age |
| Flink crash | Restore checkpoint and replay Kafka; version and event ID protect downstream writes |
| Redis unavailable | Fall back to bounded authoritative reads; checkout remains independent of cache |
| Channel API failure | Retry and coalesce updates; reconcile; freeze or reduce delegated capacity where safe |
| POS offline | Enforce local exclusive quota; durable sales log; reconcile on reconnect |
| Expiry worker crash | Retry durable overdue reservations; no new allocation until successful release |
| Region failure | Fence previous writer; establish committed state and ownership before promoting replacement |
| Bad deployment / replay | Rebuild read models into shadow namespace; validate before switching; suppress external side effects |

Availability is a goal, not a guarantee. Define regional RPO/RTO through business requirements and recovery testing. Multi-AZ mitigates some failures; multi-region failover trades availability for stock correctness during ambiguity. Store unacknowledged outbox events durably, back up authoritative state, and rehearse restore/reconciliation. A stale cache cannot resolve uncertain ownership.

## Monitoring, security and testing

### Service-level indicators

- Oversell rate = accepted orders affected by unavailable inventory / accepted orders, with a documented cohort and cancellation reason taxonomy. Target <0.01%; also measure zero invariant violations in controlled concurrency tests.
- Reservation p95/p99 latency, error rate, stockout rate and conditional conflict rate (legitimate stockouts are not service failures).
- Commit-to-channel freshness, POS upload age, Kafka consumer lag, outbox oldest pending age, Flink checkpoint health, cache version lag and overdue HELD reservations.
- Reconciliation variance, duplicate command rate, return-to-sellable delay, throttled partner calls and DLQ volume.

Use Grafana/Prometheus and CloudWatch alerts with actionable runbooks. Trace command ID, event ID and aggregate version across services. Avoid per-SKU high-cardinality metric labels; use sampled traces or top-key reports. Airflow handles scheduled checks, backfills and reconciliation, not synchronous reservation deadlines.

### Security and governance

Authenticate channels and devices using appropriate credentials; authorize each channel and location separately. Use least-privilege IAM, private networking where appropriate, TLS, encryption at rest, secrets management, audit logs, signed webhooks and replay protection. Inventory events should not contain payment-card data or unnecessary customer PII. Define schema ownership, data retention, deletion policies and data lineage from transactional events to analytics models. Protect adjustment and quota-transfer operations with explicit authorization and audit.

### Acceptance test plan (not executed)

| Test | Expected result |
|---|---|
| 10,000 distinct concurrent requests for 100 units | No more than 100 active one-unit holds before any release/restock |
| Retried reservation command after timeout | Same result; no duplicate hold |
| Confirm and expiry race | Exactly one valid terminal state; no double release |
| Duplicate return approval | Sellable stock increases once |
| Out-of-order event versions 42, 44, 43 | No state regression; repair missing deltas if applicable |
| Kafka outage after DB commit | Durable event eventually republishes after recovery |
| Offline POS with quota of 3 | Fourth sale refused from that quota |
| Partner accepts stale in-stock view | Central authorization rejects or partner quota prevents oversell |
| Damage exceeds free stock | Freeze new promises and investigate deficit |
| Regional failover with uncertain prior writer | Reject new reservations until safe ownership is established |

Measure actual throughput, latency and consistency using a reproducible workload, including hot keys, retries and failure injection. Verify invariant and ledger totals against the current-state table. Do not claim the scale targets as achievements until those tests are performed.

## Trade-offs

| Decision | Benefit | Cost / limitation |
|---|---|---|
| Atomic DynamoDB transactions | Prevent concurrent over-allocation in a stock pool | Additional capacity and contention |
| Event ledger plus snapshot | Auditability and fast checkout | Storage and projection complexity |
| Kafka + Flink | Replayable, decoupled projections | Eventual consistency, operations burden |
| Redis | Fast availability displays | Stale views, invalidation complexity |
| Exclusive channel allocations | Safe offline or non-integrated selling | Stranded stock and quota balancing |
| Single regional writer | Clear ownership and consistency | Failover may temporarily block writes |
| Snowflake + dbt | Analytics isolation and modeled KPIs | Separate compute and data freshness costs |

Cost controls include compact events, batching asynchronous writes where supported, autoscaling based on observed demand, retention policies, Parquet archives, incremental dbt models and limiting unnecessary per-channel fan-out. Evaluate a simpler transactional relational database plus outbox for a smaller retailer before adopting the full stack.

## Implementation roadmap

This repository currently contains architecture documentation, a supplied image and illustrative event data. No cloud resources or runnable pipeline are included.

1. Build a local reservation service and transactional stock model; test concurrent holds, confirms, releases and retries.
2. Add durable outbox publication, Kafka, versioned consumers and a Redis read model.
3. Implement deadline workers, offline POS quota simulation and return inspection commands.
4. Add Flink projections, channel adapters, archive ingestion and replay tests.
5. Build Snowflake/dbt analytical models and dashboard queries using synthetic events.
6. Add infrastructure as code, CI tests, observability and controlled load/failure tests; publish actual metrics and limitations.

Suggested local prototype: Python/FastAPI, PostgreSQL transactions and outbox, Kafka, Redis and Docker Compose. This is a lower-cost development alternative, not identical to production DynamoDB semantics. Port and validate the transactional design separately when deploying to AWS.

## Repository structure

```text
real-time-inventory-sync-across-sales-channels/
├── README.md
├── assets/
│   └── architecture.png
└── examples/
    └── inventory-event.json
```

## References

- Provided **Real-Time Inventory Sync Across Sales Channels** interview scenario, solution walkthrough and architecture image. The design above refines the supplied material rather than claiming it as an implemented project.
- Joe Reis and Matt Housley, *Fundamentals of Data Engineering* (2022), chapters 2, 3, 7–9: lifecycle, architecture, ingestion, transformations and serving.
- Martin Kleppmann, *Designing Data-Intensive Applications* (2017), chapters 6–9 and 11: partitioning, transactions, distributed failures, consistency and streaming.
- Paul Crickard, *Data Engineering with Python* (2020), chapters 7, 9 and 13: idempotency, monitoring and Kafka streaming.
- [DynamoDB TransactWriteItems](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
- [DynamoDB transaction behavior](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html)
- [AWS transactional outbox pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)
- [DynamoDB TTL](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/TTL.html)
- [DynamoDB Global Tables behavior](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/V2globaltables_HowItWorks.html)
- [Redis keyspace notifications](https://redis.io/docs/latest/develop/use/keyspace-notifications/)
- [Apache Kafka partition ordering (conceptual reference)](https://kafka.apache.org/20/documentation/)

---

**Key takeaway:** Real-time inventory synchronization makes availability visible. Atomic reservations and exclusive inventory ownership make availability safe to promise.
