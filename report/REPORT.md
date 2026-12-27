# IS3221 Cloud architecture lab report

Dec 27, 2026 · Sandipa Devage · UCSC IS3221, Deep Root Series

## Summary

Taking inventory off the request path cut median order latency from 341 ms to 11 ms and raised throughput from 30.9 to 414 orders/s, at the cost of eventual consistency. The transactional outbox then removed the lost-event bug that plain Kafka publishing introduced.

Repository: [github.com/SandipaDevage/krish-enterprise-architecture-lab](https://github.com/SandipaDevage/krish-enterprise-architecture-lab). It has one commit per stage, so `git diff` between commits shows what each change cost in code.

### Environment and deviations

- Windows, Git Bash, Node.js 24.22.1 and Docker Desktop (Postgres 16, Redis 7, Kafka 3.9.1 in KRaft mode).
- No AWS account: the FX service ran locally with `npm run dev` (the same handlers, with its 120 ms simulated latency), and `FX_API_URL` pointed at `http://localhost:4000`.

## 1. Results

Each stage kept the same 200-order load test, so the rows compare directly. Load-test screenshots for every row are in `report/screenshots/` in the repository.

| Stage and run | Status codes | FX source | Throughput (orders/s) | p50 (ms) | p95 (ms) |
| --- | --- | --- | --- | --- | --- |
| 1 Synchronous HTTP | 201 ×150, 409 ×50 | none 50, api 150 | 30.9 | 341 | 358 |
| 1 Synchronous, inventory at 800 ms | 201 ×150, 409 ×50 | none 50, api 150 | 10.7 | 947 | 956 |
| 2 Cache, cold | 201 ×150, 409 ×50 | none 50, api 7, cache 143 | 43.2 | 218 | 370 |
| 2 Cache, warm | 201 ×150, 409 ×50 | none 50, cache 150 | 44.7 | 218 | 280 |
| 2 Redis stopped (50 orders, no stock reset) | 201 ×34, 409 ×16 | none 13, api 37 | 28.3 | 342 | 400 |
| 3 Kafka events | 202 ×200 | none 50, api 10, cache 140 | 428.3 | 12 | 156 |
| 4 Transactional outbox | 202 ×200 | none 50, api 10, cache 140 | 414.2 | 11 | 145 |
| 4 Kafka stopped (20 orders, TSHIRT-001) | 202 ×20 | none 5, api 10, cache 5 | 80.6 | 141 | 223 |

`none` is a USD order, which needs no conversion. The 409s are HOODIE-003 selling out at 50 units; from Stage 3 they return 202 and become REJECTED later.

### Failure tests

| Test | What happened |
| --- | --- |
| 1.5 Inventory stopped (Stage 1) | Not captured. By design the order call fails with inventory, so the order is lost. |
| 2.3 Redis stopped | All 50 orders processed; FX fell back to the API (37 calls). |
| 3.5 Inventory stopped (Stage 3) | 30 of 30 orders got 202 and stayed PENDING, then all settled after the restart. |
| 3.6 Kafka stopped (Stage 3) | 500 returned, yet order 9850333d was saved and stays PENDING. |
| 4.2 Kafka stopped (Stage 4) | 20 of 20 got 202; the outbox held 20 events and published them when Kafka returned. |
| 4.3 Outbox replayed | 220 events re-sent, each logged as a duplicate; stock unchanged (66 / 2 / 894). |

Extra finding from 4.2: the order service’s Kafka consumer gave up during the outage and did not rejoin, so its 20 orders stayed PENDING until a restart. Production needs an alert on consumer lag.

## 2. Answers

### Stage 1: Synchronous

**Q1.1** The three `await timed(...)` calls in `placeOrder()` run one after another: the FX rate, then the inventory reservation, then the `INSERT`. Each `await` blocks until the previous step returns, so the customer waits for the sum. One measured order shows it: fxMs 159 + inventoryMs 243 + dbMs 23 ≈ totalMs 426.

**Q1.2** With `Promise.all`, the wait becomes the slower of FX and inventory plus the write: about 243 + 23 ms instead of 426 ms. The coupling stays: either dependency failing still fails the order, inventory still caps throughput, and the stock leak in Q1.5 remains.

**Q1.3** Every order placed while inventory was down failed, because the order service cannot accept anything without inventory’s answer. At the measured 30.9 orders/s, a one-minute outage under this load loses up to about 1,850 orders.

**Q1.4** Inventory went from 200 to 800 ms and p50 from 341 to 947 ms: every order got about 600 ms slower, because the call sits on every request’s path. Throughput fell from 30.9 to 10.7 orders/s, as Little’s law predicts: 10 concurrent requests ÷ 0.947 s ≈ 10.6 orders/s.

**Q1.5** If the `INSERT` fails after the reservation succeeds, the stock stays reserved for an order that does not exist, and those units cannot be sold. A synchronous fix needs a compensating call that releases the reservation. That call can fail too, so it needs retries, an idempotent release endpoint and a reconciliation job. The alternatives are two-phase commit, which is slow and fragile, or reservations that expire unless confirmed.

### Stage 2: Cache

**Q2.1** The cold run made 7 API calls for 3 rates because of a cache stampede. Ten orders arrive at once, all miss the empty cache, and several call the API before the first one has written its answer back. Request coalescing (single-flight) prevents it: keep one in-flight promise per key, so concurrent misses for USD-LKR share one API call. A short Redis lock (`SET key NX`) does the same across several service instances.

**Q2.2** The cache should follow the FX service’s `cache-control: max-age`, because the source knows its rate changes at the end of each minute. A fixed 30 s TTL can serve last minute’s rate for up to 30 s after it changed, or expire early and waste calls.

**Q2.3** Failing open is wrong when the cache protects something. With Redis down, every order called the FX API: 37 calls for 50 orders, against 0 with a warm cache. At Stage 3’s 428 orders/s that would exceed the FX API’s 50 requests/s throttle and turn a Redis outage into 429 errors. It is also wrong when correctness depends on the data in Redis, such as rate-limit counters, locks or idempotency keys.

**Q2.4** The 200 ms inventory reservation is still slow. The cache removed about 123 ms of FX time (p50 341 → 218 ms), but every order still waits for inventory synchronously, and that is now most of what is left. The cold run’s higher p95 (370 ms) is the stampede misses paying full FX latency.

### Stage 3: Events

**Q3.1** p50 fell from 218 to 12 ms and throughput rose from 44.7 to 428.3 orders/s. The 200 ms of inventory work moved off the request path: the service answers 202 after the FX lookup, the `INSERT` and the publish, and inventory reserves afterwards. That time reappears as the gap between 202 and CONFIRMED.

**Q3.2** The front-end must treat 202 as “received”, not “confirmed”: show a processing state and poll `GET /orders/:id` (or listen for a push) until CONFIRMED or REJECTED. It must explain a rejection that arrives later, not take payment before confirmation, and time out an order that stays PENDING too long.

**Q3.3** The service writes to two systems that share no transaction. In 3.6 the `INSERT` committed, the publish failed, and nothing retried it, so order 9850333d stays PENDING. Publishing first only reverses the failure: if the `INSERT` then fails, inventory reserves stock for an order that does not exist. The two writes must become one atomic write, which is what the outbox does.

### Stage 4: Outbox

**Q4.1** `FOR UPDATE` locks the rows a relay picks, so two relay instances never send the same batch at once. `SKIP LOCKED` lets the second relay pass over those rows instead of waiting, so both work in parallel.

**Q4.2** `INSERT INTO reservations ... ON CONFLICT DO NOTHING` in inventory’s `reserve()`. Because `order_id` is the primary key, a repeated order inserts nothing and gets the first answer back without touching stock. All 220 duplicates were logged, and stock stayed at 66 / 2 / 894.

**Q4.3** It is not worth it when a lost or late event is acceptable (analytics, best-effort notifications), or when there is only one write, such as a service that only publishes. It is also overkill for a small system where a retry plus a nightly reconciliation is enough, and unnecessary where change data capture from the database log (Debezium) already exists.

**Q4.4** Three instances each own one partition and the fourth sits idle, because a partition goes to exactly one consumer in a group. The idle one is a hot standby; using all four needs at least four partitions.

**Q4.5** On AWS, Lambda writes each order to DynamoDB, and DynamoDB Streams acts as the outbox, because the stream record comes from the same write. A stream Lambda publishes `OrderPlaced` to EventBridge, which routes it to SQS. The inventory Lambda reserves stock with a conditional write (`attribute_not_exists(orderId)`) and returns the result the same way, with dead-letter queues for repeated failures.

## 3. ADR-001: Order → inventory communication

### Context

Every order must reserve stock in inventory, which takes about 200 ms. Synchronous HTTP added that latency to every order (p50 341 ms; 947 ms with inventory at 800 ms), lost every order during an inventory outage, and leaked stock when the `INSERT` failed. Publishing directly to Kafka (Stage 3) fixed the first two but lost an event when Kafka was down.

### Decision

The order service saves the order and an `OrderPlaced` outbox row in one Postgres transaction and answers 202. A relay publishes outbox rows to Kafka every 500 ms, retrying until Kafka accepts them. Inventory reserves stock idempotently by order ID and publishes the result, which marks the order CONFIRMED or REJECTED.

### Alternatives considered

| Alternative | Why it was rejected |
| --- | --- |
| Hardened synchronous HTTP (timeouts, retries, circuit breaker, `Promise.all`) | Orders still fail when inventory is down, throughput stays near 31 orders/s, and leaked stock needs compensation. |
| Direct Kafka publish (Stage 3) | The dual write loses events, as reproduced in 3.6. |
| Two-phase commit across Postgres and Kafka | Kafka cannot join a Postgres transaction; two-phase commit blocks and is fragile. |
| Change data capture (Debezium) | No polling, but it adds Kafka Connect to run. It stays an upgrade path, since it can read this outbox table. |

### Consequences

- **Good:** p50 fell from 341 to 11 ms, and throughput rose from 30.9 to 414 orders/s.
- **Good:** orders are accepted while inventory or Kafka is down; none of the 20 orders in 4.2 were lost.
- **Bad:** eventual consistency, so the front-end must poll and explain late rejections.
- **Bad:** at-least-once delivery, so every consumer must be idempotent (4.3 delivered 220 events twice).
- **Bad:** more to run: a growing outbox table, a poller adding up to 500 ms and constant database load, and alerts for consumer lag and stuck PENDING orders.

## 4. Cloud and GitOps (Part 1)

GitHub deploys to AWS with a short-lived token instead of a stored access key. The only secret in the repository is the deploy role’s ARN, which is useless without a matching token.

1. The deploy job (`permissions: id-token: write`) asks GitHub for a signed OIDC token. Its `aud` is `sts.amazonaws.com`, and its `sub` names the repository and branch, such as `repo:SandipaDevage@<owner-id>/krish-enterprise-architecture-lab@<repo-id>:ref:refs/heads/main`.
2. `configure-aws-credentials` sends the token to AWS STS (`AssumeRoleWithWebIdentity`). STS checks the signature against the registered GitHub OIDC provider, then requires `aud` and `sub` to match the role’s trust policy exactly.
3. STS returns credentials that expire within an hour, for a role limited to resources named `fx-rate-service-*`.

**What the `sub` condition protects against.** Any GitHub workflow can get a token with `aud = sts.amazonaws.com`, so a policy checking only `aud` would let anyone’s repository deploy to, or delete from, this account. `sub` pins trust to one repository and one branch, refusing forks, pull requests and other branches. The immutable format adds numeric IDs, so a stranger who recreates a deleted repository under the same name is not trusted.

**In this lab.** With no AWS account, the role was never created: the build job runs on every push, and the deploy job stops at the step that assumes the role.
