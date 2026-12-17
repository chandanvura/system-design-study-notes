# How we scaled the GitHub API with a sharded, replicated rate limiter in Redis

- **Company:** GitHub
- **Blog Index:** https://blog.github.com/engineering/infrastructure/
- **Primary Source Article:** [How we scaled the GitHub API with a sharded, replicated rate limiter in Redis](https://blog.github.com/engineering/infrastructure/how-we-scaled-github-api-sharded-replicated-rate-limiter-redis/)
- **Published:** 2021-04-05 (Updated 2023-03-23)
- **Themes:** Caching, Reliability & Resilience
- **Scale / Domain:** GitHub API rate limiting (e.g., 5,000-request windows, E-Tag `304 Not Modified` exemptions, `X-RateLimit-*` headers) across a multi-datacenter Ruby/Rails API fleet

---

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
GitHub's API enforces per-client rate limits (e.g., 5,000 requests per window) and surfaces remaining quota and reset timestamps via `X-RateLimit-Remaining` and `X-RateLimit-Reset` HTTP response headers. The legacy rate limiter stored two separate keys per client in a single shared Memcached cluster:
1. A counter key (`#{key}`) tracking requests used in the current window.
2. A companion timestamp key (`#{key}:reset_at`) storing when the current window expires.

On each request, the application checked whether `used > limit` and `reset_at > now`, and incremented (or initialized) the keys in Memcached.

### Bottlenecks & Failure Modes
1. **Multi-datacenter Memcached split:** GitHub's infrastructure was migrating from a single global shared Memcached pool to **one Memcached cluster per datacenter** for general application caching. While local-DC caching works for disposable cache items, splitting rate-limit state per datacenter causes inconsistent, non-global rate limiting whenever a client's requests route across multiple datacenters.
2. **Cache eviction destroying active rate-limit state:** The rate limiter shared Memcached memory with general application caches. Under memory pressure, Memcached's LRU eviction evicted active rate-limit keys:
   - Evicting both keys granted clients unexpected "fresh" rate-limit windows mid-period.
   - Worse, **partial eviction** sometimes evicted only `#{key}:reset_at` (while keeping `#{key}`) or vice versa—leaving a client with their old high `used` count paired with a newly minted future `reset_at` timestamp.
3. **Lack of atomicity:** Multi-key read/check/increment operations in Memcached were non-atomic, allowing race conditions when resetting expired windows or updating paired keys.

### Trigger for Change
The planned architectural move to per-datacenter Memcached clusters meant the legacy rate limiter would silently break cross-DC enforcement, while shared-pool evictions were already corrupting active windows. GitHub needed a dedicated, isolated, horizontally scalable, and atomic rate-limiting backend.

---

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
1. **Dedicated Redis Backend with Client-Side Sharding:**
   - Moved rate-limit state onto isolated Redis clusters (separate from volatile application caches) so rate-limit data is never evicted by unrelated cache pressure.
   - The Ruby application performs **client-side sharding**, deterministically hashing each rate-limit key to select which Redis shard/cluster handles reads and writes.
2. **Single Primary + Multiple Replicas per Shard:**
   - Because Redis is single-threaded/CPU-bound for command execution, each shard pairs **one primary** (handling writes/increments) with **several read replicas** (handling initial limit checks) to scale read-heavy check traffic.
3. **Atomic Lua Scripts (`CHECK_SCRIPT` and `RATE_SCRIPT`):**
   - Replaced multi-round-trip Memcached commands with server-side Lua scripts executed atomically on Redis.
4. **Application-Managed Expiration (`:exp` Key + Delayed Redis `EXPIREAT`):**
   - After hitting two subtle distributed systems bugs with Redis TTLs in production (detailed below), GitHub stopped relying on Redis `TTL` to determine window boundaries.
   - Instead, `RATE_SCRIPT` stores an explicit Ruby-computed `next_expires_at` timestamp in a companion key (`rate_limit_key .. ":exp"`), and sets Redis `EXPIREAT` to **`next_expires_at + 1` second** solely for garbage-collecting dead keys after the window has safely passed.
5. **Feature-Flagged Dual-Backend Rollout (`MemcachedBackend` -> `RedisBackend`):**
   - Abstracted persistence behind `MemcachedBackend` and `RedisBackend` interfaces delegated by `Throttler`, ramping traffic percentages via feature flags with zero-deploy rollback capability.

### Data Flow & Lifecycle
1. **Request Arrival (Check Phase — `CHECK_SCRIPT` on Replica):**
   - The API server hashes the client's rate-limit key to a Redis shard and runs `CHECK_SCRIPT` on a **read replica** passing `KEYS[1]` (`rate_limit_key`) and `ARGV[1]` (`current_time` from Ruby).
   - `CHECK_SCRIPT` reads `rate_limit_key` and `rate_limit_key .. ":exp"`.
   - **Crucial stale-replica guard:** If `expires_at` is missing or `expires_at < current_time` (even if the replica has not yet received a key-expiration replication event from its primary), `CHECK_SCRIPT` ignores the stale counter and returns `{nil, nil}` so the app treats it as a fresh window.
2. **Early Rejection Path (Single DB Call):**
   - If `tries >= limit` and the window is active, the Ruby `Throttler` immediately builds the `429` / `403` rejection response and populates `X-RateLimit-*` headers **directly from the Step 1 `CHECK_SCRIPT` result**—making *no* second call to Redis (eliminating the race where a window expires between check and response header population).
3. **Request Execution & Conditional Increment (`RATE_SCRIPT` on Primary):**
   - GitHub exempts `304 Not Modified` responses (when clients send valid E-Tags) from rate-limit charges, so incrementing happens after request execution completes (if not `304`).
   - The app sends `RATE_SCRIPT` to the shard's **Redis primary** with `increment_amount`, `next_expires_at`, and `current_time`.
   - If `expires_at` is absent or `< current_time`, `RATE_SCRIPT` atomically resets `rate_limit_key = 0`, sets `expires_at_key = next_expires_at`, schedules `EXPIREAT` on both keys for `next_expires_at + 1`, and executes `INCRBY`, returning `{ current, expires_at }` to populate response headers.

### Before vs. After Comparison
| Dimension | Before (Shared Memcached) | After (Sharded, Replicated Redis) |
|---|---|---|
| **Storage Isolation** | Shared Memcached pool with general app caches; LRU eviction corrupted active rate-limit keys | Dedicated Redis shards isolated from app cache eviction |
| **Multi-DC Consistency** | Moving to per-DC Memcached would split counters across DCs | Dedicated shared Redis cluster architecture with consistent client-side sharding |
| **Scaling Topology** | Single shared Memcached tier | Horizontally sharded in Ruby app; each shard has 1 Primary (writes) + multiple Replicas (reads) |
| **Operation Atomicity** | Non-atomic multi-key Memcached reads/writes (`key` & `key:reset_at`) | Atomic Lua scripts (`CHECK_SCRIPT` & `RATE_SCRIPT`) |
| **Window Expiration & Headers** | Memcached key + `reset_at` vulnerable to partial eviction; initial Redis TTL attempt caused 1s reset wobble & stale-replica `Remaining: 5000` bug | Explicit `:exp` timestamp stored in Redis, checked against Ruby `current_time`, `EXPIREAT` delayed by `+1s`, and single-call rejection headers |

### Architecture & Interaction Diagram

```mermaid
flowchart TD
    Client["API Client<br/>(Sends Request + Optional E-Tag)"] -->|"HTTPS API Call"| Rails["GitHub Rails API Server<br/>(Throttler + Client-Side Shard Hash)"]
    Rails -->|"1. CHECK_SCRIPT<br/>(Read current tries & :exp)"| Rep["Redis Shard Replicas<br/>(Scale Read Checks)"]
    Rep -->|"Stale if :exp < now<br/>Return nil, nil or active count"| Rails
    Rails -->|"If over limit: Reject immediately<br/>(Use Step 1 state for headers)"| Client
    Rails -->|"2. Execute API Request<br/>(Skip charge if 304 Not Modified)"| AppLogic["GitHub API Handler"]
    AppLogic -->|"3. RATE_SCRIPT<br/>(Reset if expired + INCRBY + EXPIREAT +1s)"| Pri["Redis Shard Primary<br/>(Atomic Writes)"]
    Pri -->|"Async Replication + Key Deletes"| Rep
```

```mermaid
sequenceDiagram
    participant Client as "API Client"
    participant App as "Rails Throttler"
    participant Rep as "Redis Replica"
    participant Pri as "Redis Primary"

    Client->>App: "API Request"
    App->>Rep: "EVAL CHECK_SCRIPT (key, ruby_now)"
    alt "expires_at < ruby_now (even before replica eviction)"
        Rep-->>App: "Returns {nil, nil} (fresh window)"
    else "Active window & tries >= limit"
        Rep-->>App: "Returns {tries, expires_at}"
        App-->>Client: "Reject immediately using Step 1 headers (no 2nd DB call)"
    end
    Note over App,Pri: "If allowed and response != 304 Not Modified"
    App->>Pri: "EVAL RATE_SCRIPT (key, inc, next_exp, ruby_now)"
    Pri-->>App: "Returns {current, expires_at}"
    App-->>Client: "200 OK + X-RateLimit-Remaining / X-RateLimit-Reset"
```

---

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **GitHub's MySQL-Backed KV Store (`GitHub::KV`):**
   - *Why rejected:* Rate-limit updates are write-heavy (nearly every non-304 API request must increment a counter). Routing that write volume to MySQL primaries—which were already heavily loaded—would strain primary capacity and add unnecessary durable disk/replication overhead for ephemeral window counters.
2. **Using Redis `TTL` / `PTTL` + `Time.now` for `X-RateLimit-Reset`:**
   - *Why rejected:* Caused **"reset timestamp wobble"** (e.g., jumping between `10:00:00` and `10:00:01` across consecutive requests) because wall-clock time elapses between Redis computing `TTL` and Ruby adding `Time.now.to_i`, crossing integer second boundaries unpredictably. Even `PTTL` only shrinks the wobble window rather than eliminating it.
3. **Using Redis `TIME` Inside Lua Scripts as the Sole Clock Source:**
   - *Why rejected:* While Redis 5+ allows `TIME` inside Lua scripts, using Redis's system clock made unit and integration testing painful. Using Ruby's `current_time` as the source of truth let engineers use `Timecop` to deterministically time-travel through expired windows in tests without sleeping against real Redis clocks.

### Downsides & Operational Costs Accepted
- **Doubled key storage footprint:** Persisting an explicit companion `:exp` key alongside every rate-limit counter key roughly doubled the number of keys stored in Redis compared to relying solely on native Redis TTL metadata.
- **Residual post-request increment race (`304 Not Modified`):** Because GitHub defers incrementing the counter until *after* the request finishes (to avoid charging clients for `304 Not Modified` E-Tag hits), concurrent requests arriving near the final allowed request can slightly overshoot the rate limit while in flight. (GitHub noted a future improvement would be incrementing on arrival and refunding on `304`.)
- **Clock skew sensitivity:** Passing `current_time` from Rails application servers assumes application host clocks are reasonably synchronized via NTP; the `+1` second buffer on `EXPIREAT` (`next_expires_at + 1`) mitigates minor clock drift between Ruby hosts and Redis primaries.
- **Client-side sharding rigidity:** Sharding in the application layer avoids proxy hops but requires careful operational planning when resharding/rebalancing Redis clusters.

### Industry & Cross-Company Comparison
- **GitHub vs. Stripe (Rate Limiter Pattern):** GitHub explicitly drew inspiration from Redis's documentation and Stripe's classic Ruby+Redis rate-limiting blog post, then extended the pattern to handle **primary/replica split reads** and **replica expiration lag**.
- **GitHub vs. Cloudflare (`1.1.1.1` DNS Cache) & OpenAI (`Habitat` Caching):** Whereas Cloudflare focused on extreme per-entry RAM layout optimization in Rust for a read-mostly DNS cache, and OpenAI focused on multi-tenant noisy-neighbor isolation and read-through caching in front of Cosmos DB, GitHub's caching challenge was **atomic read-check + write-increment consistency across replicas** under shared-pool eviction hazards.

---

## 4. Core Concepts Explained

### Concept 1: How Redis Replica Expiration Works (and Why Replicas Serve "Expired" Keys)
- **Mechanics:** In Redis, **only the primary** expires keys (either lazily when a client accesses an expired key, or via periodic random sampling). **Replicas never independently expire keys based on their own clock**—they wait for the primary to replicate a `DEL` command once the primary expires the key.
- **Failure Modes:** If you route reads (`CHECK_SCRIPT`) to replicas and writes (`RATE_SCRIPT`) to the primary, a replica can continue serving a key whose TTL has already passed if nobody has touched that key on the primary recently.
- **Mitigation:** Store the logical expiration timestamp explicitly in the data (`:exp` key) and have read paths validate `expires_at < now` in application/Lua logic, treating expired-but-uncollected replica keys as `nil`.

### Concept 2: Two-Phase Check-Then-Act Consistency Across Primary & Replicas
- **Mechanics:** Splitting a request into two DB round-trips—Step 1 (read replica to decide allow/reject) and Step 2 (write primary to increment/fetch headers)—introduces a classic TOCTOU (Time-of-Check to Time-of-Use) race across window boundaries.
- **Failure Mode Observed:** GitHub saw requests rejected by Step 1 (stale/full window on replica) but returning `X-RateLimit-Remaining: 5000` from Step 2 (because the window rolled over on the primary milliseconds later).
- **Invariant:** Once a request is rejected at Step 1, short-circuit immediately and build headers exclusively from Step 1's snapshot—never issue a second read/write to populate rejection metadata.

### Concept 3: Server-Side Atomic Execution via Redis Lua Scripts
- **Mechanics:** Redis executes Lua scripts (`EVAL` / `EVALSHA`) atomically on its single main event thread; no other client command can interleave between reading `:exp`, resetting a stale counter, setting `EXPIREAT`, and running `INCRBY`.
- **When to Use:** Whenever rate limiters, distributed locks, or inventory counters require conditional read-modify-write across multiple keys (`key` and `key:exp`) without optimistic-locking retry loops (`WATCH`/`MULTI`/`EXEC`).

### Concept 4: Client-Side Sharding vs. Server-Side Cluster Routing
- **Mechanics:** In client-side sharding, the application computes `hash(key) % N` (or consistent hash) to pick one independent Redis primary+replica cluster, rather than using Redis Cluster's `MOVED`/`ASK` slot redirects or an external proxy (like Twemproxy).
- **Trade-offs:** Zero extra network hop and trivial per-shard scaling (just add read replicas to a hot shard), at the cost of application-managed shard maps and manual key migration when changing shard count.

---

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to bring it up:** Classic *"Design a distributed API rate limiter"* interviews, or questions about *"Redis primary-replica consistency pitfalls"* and *"Migrating stateful middleware with zero downtime."*
- **30-second pitch:** *"Don't just say 'put a counter in Redis with EXPIRE.' At GitHub's scale, sharing Memcached with app caches caused evictions that corrupted rate-limit windows, so they moved to dedicated, client-sharded Redis clusters with 1 primary and multiple read replicas per shard, driven by atomic Lua scripts. The real production lessons were two subtle bugs: computing reset headers from `TTL + Time.now` caused 1-second timestamp wobble, and Redis replicas don't expire keys independently—causing rejected requests to show `Remaining: 5000` until GitHub stored explicit `:exp` timestamps, ignored expired replica reads in Lua, and eliminated the second DB call on rejections."*
- **Key numbers & details to cite:** `CHECK_SCRIPT` + `RATE_SCRIPT` in Lua, `:exp` companion key (`EXPIREAT` set to `next_expires_at + 1`), `X-RateLimit-Remaining: 5000` rejection anomaly, `304 Not Modified` E-Tag exemption.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did GitHub see rejected API requests that still returned `X-RateLimit-Remaining: 5000`?*
   **A:** Two issues combined: (1) Step 1 checked a Redis replica where the expired previous window's key hadn't been deleted by the primary yet, so it rejected the request; (2) Step 2 still ran an increment/read against the Redis primary to populate `X-RateLimit-*` headers, and the primary lazily expired the old window and returned a fresh `5000` budget. GitHub fixed this by validating an explicit `:exp` timestamp inside `CHECK_SCRIPT` (ignoring expired replica data) and skipping Step 2 entirely when Step 1 rejects.
2. **Q:** *Why not just use Redis's built-in `TTL` command to compute `X-RateLimit-Reset`?*
   **A:** Adding `TTL` (returned from Redis) to `Time.now.to_i` (in Ruby) suffers from boundary-crossing clock wobble: if a second boundary ticks between the Redis `TTL` evaluation and Ruby's `Time.now`, consecutive requests return reset timestamps that jump back and forth by 1 second (e.g., `10:00:00` then `10:00:01`). Persisting the explicit `expires_at` timestamp in a `:exp` key guarantees deterministic, stable headers across requests.
3. **Q:** *Why store `current_time` from Ruby instead of calling Redis's `TIME` command inside the Lua script?*
   **A:** Calling Redis `TIME` ties business logic to the Redis server's real wall clock, making automated tests slow or awkward (you'd have to sleep or mock Redis clocks). Passing `current_time` from Ruby enabled fast, deterministic tests using `Timecop` to time-travel across expired windows.
4. **Q:** *Why did GitHub increment the counter after the request instead of before, and what edge case does that create?*
   **A:** GitHub doesn't charge API clients for conditional `304 Not Modified` responses (E-Tag cache hits), which is only known after executing the request. The accepted edge case is that concurrent requests sent right as the client hits their final allowed call can slip past `CHECK_SCRIPT` before the first request finishes and increments. Moving to "increment up front, refund on 304" closes that gap.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why don't Redis replicas expire TTL keys on their own, and how does this break a read-replica-checked rate limiter?
   **Answer / Rubric:** Redis primaries expire keys lazily on access or via periodic sampling and replicate `DEL` commands to replicas; replicas never expire keys independently. A read-only `CHECK_SCRIPT` hitting a replica can read an expired window's counter unless the script checks an explicit `:exp` timestamp against `current_time`.
2. **Prompt / Front:** In GitHub's `RATE_SCRIPT`, why is `EXPIREAT` set to `next_expires_at + 1` instead of `next_expires_at`?
   **Answer / Rubric:** To separate logical window expiration (enforced deterministically via the `:exp` key value compared against Ruby `current_time`) from Redis memory garbage collection, ensuring minor clock skew between Ruby app hosts and Redis primaries never causes Redis to delete an active window prematurely.
3. **Prompt / Front:** Why did GitHub reject `GitHub::KV` (MySQL-backed KV) for rate limiting?
   **Answer / Rubric:** Rate limiting is write-heavy (virtually every non-304 API request increments a counter), which must hit a primary database. Sending that write volume to already-busy MySQL primaries would needlessly overload relational storage capacity.

### Small-Scale & Side-Project Adaptation
- **For a 1–3 person team:**
  - Start with a **single managed Redis instance** (or Upstash/ElastiCache) rather than client-sharded primary+replica topologies—a single Redis node easily handles tens of thousands of Lua rate-limit ops/sec.
  - Still adopt GitHub's **atomic Lua script + explicit window timestamp** (or fixed-window bucket suffix like `ratelimit:{client_id}:{epoch_minute}` with `EXPIRE` > window length) so you avoid both race conditions and TTL clock wobble without needing a companion `:exp` key.
  - Keep the persistence backend behind a thin `RateLimiterBackend` interface from day one so you can swap from in-memory (local dev) -> single Redis -> sharded Redis behind a feature flag without touching API middleware.
