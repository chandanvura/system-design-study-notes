# How we saved 100 terabytes of memory by optimizing 1.1.1.1’s DNS cache

- **Company:** Cloudflare
- **Blog Index:** https://blog.cloudflare.com/
- **Primary Source Article:** [How we saved 100 terabytes of memory by optimizing 1.1.1.1’s DNS cache](https://blog.cloudflare.com/dns-cache-memory-optimization-1111/)
- **Published:** 2026-08-27
- **Themes:** Caching, Networking / Edge / Service Mesh
- **Scale / Domain:** Big Pineapple (1.1.1.1, Gateway DNS, DNS Firewall, AS112) storing >250 billion DNS cache entries across the global edge fleet; 1 byte per entry costs >250 GB fleet-wide; five Rust memory-layout optimizations freed ~100 TB of RAM (equivalent to ~130 Gen 13 servers), cut per-entry footprint by 56% (953 B to 420 B), raised insert throughput by +43%, and cut lookup latency by 19%

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
**Big Pineapple** is Cloudflare's Rust-based DNS platform powering **1.1.1.1**, **Gateway DNS**, **DNS Firewall**, **AS112**, and related services. At any given moment, Big Pineapple holds **over 250 billion DNS cache entries** across its global edge fleet. At that scale, a single wasted byte per cache entry consumes **over 250 GB of fleet RAM**. Furthermore, when **EDNS Client Subnet (ECS)** is enabled, authoritative DNS servers return network-specific answers, multiplying the number of cached entries per domain and amplifying per-entry memory pressure in ECS-heavy data centers.

### Bottlenecks & Failure Modes
1. **Growable Container Overhead (`Vec<T>` & `String`):** `CacheEntry` and `CacheKey` stored **8 `Vec` and `String` fields** (e.g., `answers`, `authority`, `additional`, `errors`, `tag`). Every `Vec<T>` carries an unused 8-byte `capacity` field after insertion plus overallocated spare heap slots—costing 64 bytes of struct metadata alone plus wasted heap tail space.
2. **Multiple Slice Headers & Struct Padding:** Storing `answers`, `authority`, and `additional` as separate lists meant paying 16 bytes per slice (`Box<[T]>` pointer + length) plus alignment padding, alongside separate unpacked `bool` fields.
3. **Redundant Per-Record Owner Strings:** Every cached `Record` stored a full heap-allocated `owner` domain name even though, in the majority of DNS responses (non-CNAME chains), every record's owner is identical to the `qname` already present in `CacheKey`.
4. **Rust Enum Size Bloat (`RecordData`):** Rust sum-type enums are sized to their largest variant plus tag and alignment padding. Because `RecordData::Naptr` occupied 136 bytes, the entire `RecordData` enum swelled to **144 bytes**—wasting >120 bytes on every `A` (4-byte IPv4) and `AAAA` (16-byte IPv6) record, which together represent **>80%** of DNS traffic.
5. **Allocator Fragmentation & Pointer Chasing:** Even after boxing large enum variants, individual heap allocations per record hit `jemalloc` size-class rounding waste (e.g., 40 bytes rounded up to 48) and scattered record data across the heap, causing CPU cache misses and field-by-field serialization overhead on every lookup.

### Trigger for Change
Big Pineapple wanted higher cache capacity (to boost cache hit rates and lower upstream authoritative DNS query volume) without buying additional RAM or Gen 13 servers across its global edge fleet. Profiling showed per-entry cache footprint stood at **953 bytes** (1.1 KB allocated) in production-like traffic mixes (56% `A`, 25% `AAAA`, 19% `TXT` with 1–4 records), leaving massive headroom for layout engineering.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
Cloudflare rolled out **five successive Rust data-structure and allocator optimizations** (deployed in stages from May 18, 2026 to July 6, 2026) validated with a custom `System` allocator wrapper tracking exact per-entry allocations, insert throughput, and lookup latency:

1. **Immutable Fixed Slices (`Vec<T>` / `String` -> `Box<[T]>` / `Box<str>`):** Since cached DNS entries are immutable once inserted, Cloudflare replaced all 8 growable `Vec` and `String` fields with fixed-size `Box<[T]>` and `Box<str>`. This dropped the 8-byte `capacity` field per field (**64 bytes saved per entry**) and eliminated unused heap over-allocation—saving **>15 TB** across >250B entries.
2. **Single Packed Record List + `u16` Offsets + Bitflags:** Collapsed separate `answers`, `authority`, and `additional` `Box<[Record]>` lists into **one contiguous list** indexed by two 2-byte `u16` section offsets (saving 28 bytes by replacing two 16-byte `(ptr, len)` pairs with two 2-byte offsets) and packed boolean fields into a single bitflag, eliminating alignment padding.
3. **Eliding Redundant Record Owners (`Option<Box<Name>>`):** Changed `Record::owner` to `Option<Box<Name>>`. When the record owner matches the query's `qname` (the common case), `owner` is `None` (zero heap allocation) and is reconstructed from `CacheKey` during response assembly; `Some(Box<Name>)` is allocated only when the owner differs (e.g., `A` records behind a `CNAME`).
4. **Enum Boxing (Interim Step) -> Contiguous Wire-Encoded Buffer (`Box<[u8]>`):**
   - Initially boxed large `RecordData` variants (`Txt`, `Naptr`, `Svcb`) while keeping `A`/`AAAA` inline—saving 120 bytes per `A`/`AAAA` record, but introducing `jemalloc` bin rounding waste and pointer-chasing cache misses.
   - Replaced the parsed enum list altogether with a **single contiguous `Box<[u8]>` buffer** storing each record as a **2-byte length prefix + raw DNS wire-format bytes**, while keeping top-level entry metadata (`ttl`, `inception`, `hits`, section offsets) as structured fields (avoiding full-packet wire caching so DNSSEC `DO`-flag filtering remains cheap).
5. **Reusable Thread/Insert Scratchspace Buffer:** Rather than building a `Vec<u8>` per insert and shrinking it (which often leaves unreclaimed heap tail space), Big Pineapple serializes records into a **persistent reusable scratchspace buffer**, then allocates one exact-sized `Box<[u8]>` and copies the bytes in—eliminating per-record allocations and cutting insert overhead (**+13% insert throughput** from this step alone).

### Data Flow & Lifecycle
1. **Cache Insert Path:** Upstream DNS response arrives -> records are serialized into the persistent reusable scratchspace buffer (omitting owner when identical to `qname`) -> single exact-sized `Box<[u8]>` is allocated and populated via `memcpy` -> stored under `CacheKey` with structured metadata (`ttl`, `hits`, `u16` section offsets, bitflags).
2. **Cache Lookup & Response Assembly Path:** Incoming client query computes `CacheKey` -> cache hit reads contiguous `Box<[u8]>` in CPU cache -> records without domain names (`A`, `AAAA`, `TXT`, and all DNSSEC record types) are **copied directly** into the outgoing wire packet without field-by-field serialization -> only domain-name-bearing records (`CNAME`, `NS`, `MX`, `SOA`) are parsed to apply RFC 1035 DNS name compression, restoring elided `owner == None` values from `CacheKey`.

### Before vs. After Comparison
| Dimension | Before (Legacy Cache Layout) | After (5-Step Optimized Layout) | Change |
|---|---|---|---|
| **Per-Entry Net Footprint (Benchmark)** | 953 bytes | 420 bytes | **-56%** |
| **Per-Entry Total Allocations (Benchmark)** | 1.1 KB | 461 bytes | **-58%** |
| **Cache Insert Throughput** | 625,000 entries/s | 893,000 entries/s | **+43%** |
| **Cache Lookup Latency** | 828 ns | 670 ns | **-19%** |
| **Production Resident Memory (p99 / p90)** | 9.3 GB (p99) / 6.5 GB (p90) | 5.3 GB (p99) / 3.8 GB (p90) | **-43% (p99) / -42% (p90)** |
| **Fleet Memory Footprint (>250B entries)** | Baseline | ~100 TB freed (~130 Gen 13 servers' RAM) | **~100 TB saved** |

### Architecture & Interaction Diagram
```mermaid
flowchart LR
    subgraph OLD["Before: 953 Bytes/Entry (Scattered Heap)"]
        O_CE["CacheEntry<br/>(8 Vec/String + Bools + Padding)"]
        O_VEC1["Heap: answers Vec of Record<br/>(Spare Capacity + 144B Enums)"]
        O_VEC2["Heap: authority and additional Vecs"]
        O_OWN["Heap: Redundant Owner Names<br/>(Allocated Per Record)"]
        O_CE --> O_VEC1
        O_CE --> O_VEC2
        O_VEC1 --> O_OWN
    end

    subgraph NEW["After: 420 Bytes/Entry (Contiguous & Zero-Capacity)"]
        N_KEY["CacheKey<br/>(qname, qtype, auth, Boxed tag)"]
        N_CE["CacheEntry<br/>(Metadata + Bitflags + 2x u16 Offsets)"]
        N_BUF["Single Contiguous Boxed u8 Buffer<br/>(2B Len + Wire Record Bytes,<br/>Owner Elided When Equal to qname)"]
        N_SCR["Reusable Scratchspace Buffer<br/>(Exact-Size Alloc + memcpy on Insert)"]
        N_CE --> N_BUF
        N_SCR -.->|"Single Exact Allocation"| N_BUF
        N_KEY -.->|"Restores None Owner on Read"| N_CE
    end
```

```mermaid
sequenceDiagram
    participant Client as "DNS Client (1.1.1.1 Query)"
    participant Cache as "Big Pineapple Cache"
    participant Scratch as "Reusable Scratchspace"
    participant Auth as "Authoritative DNS"

    Client->>Cache: "Lookup CacheKey (qname, qtype, DO)"
    alt "Cache Hit"
        Cache->>Cache: "Read contiguous boxed u8 buffer (670 ns)"
        Cache->>Cache: "Direct memcpy for A/AAAA/TXT/DNSSEC, restore owner from CacheKey"
        Cache-->>Client: "Wire DNS Response (19% faster)"
    else "Cache Miss"
        Cache->>Auth: "Resolve upstream query"
        Auth-->>Cache: "DNS Response Sections"
        Cache->>Scratch: "Encode records (2B len + wire bytes, drop matching owner)"
        Scratch->>Cache: "Allocate exact boxed u8 buffer + memcpy (+43% insert throughput)"
        Cache-->>Client: "Wire DNS Response"
    end
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Caching Complete Pre-Built DNS Wire-Format Messages:** Rejected because DNSSEC records are returned only when the client sets the `DO` (DNSSEC OK) bit. Storing whole wire packets would require either caching two copies per key (with/without DNSSEC, doubling RAM) or parsing and stripping DNSSEC records out of the full message on every lookup. Keeping structured top-level metadata with per-record raw wire bytes gives the best of both worlds.
2. **Keeping Parsed `RecordData` Enums with Boxed Large Variants (`Box<Txt>`, `Box<Naptr>`):** Implemented briefly as Step 4a and then superseded because boxing variants creates one separate heap allocation per record, incurring `jemalloc` size-class rounding waste (e.g., 40 B -> 48 B) and scattering data across cache lines, hurting lookup latency.
3. **Purchasing Additional RAM / Servers to Expand Cache Capacity:** Rejected because at >250B entries, adding 100 TB of DRAM costs roughly 130 Gen 13 edge servers' worth of memory hardware, power, and rack footprint—whereas memory-layout optimization paid for higher cache capacity while *improving* throughput (+43%) and latency (-19%).

### Downsides & Operational Costs Accepted
- **Loss of Random Indexing Inside a Cache Entry:** Packing records sequentially inside `Box<[u8]>` with 2-byte length prefixes means callers cannot index `records[i]` in $O(1)$—operations like round-robin rotation of `A`/`AAAA` records must scan sequentially through the small record list.
- **Record Coupling to `CacheKey`:** Eliding `owner` when `owner == qname` means a cached `Record` is no longer self-contained; response construction must always receive the `CacheKey` alongside the `CacheEntry`.
- **Selective Parsing Still Needed for Name-Bearing Rtypes:** While `A`, `AAAA`, `TXT`, and DNSSEC records can be `memcpy`'d directly into responses, records embedding domain names (`CNAME`, `NS`, `MX`, `SOA`) still require parsing to apply RFC 1035 wire name compression.
- **Rust Struct & Unsafe/Bit-Level Maintenance Discipline:** Careful attention to struct field alignment, `u16` section offsets, and bitflags is required whenever new fields are added so padding does not silently creep back in.

### Industry & Cross-Company Comparison
- **Industry Standard (Memcached Slabs / Redis `ziplist`/`listpack`):** Memcached avoids allocator fragmentation via slab classes, and Redis packs small hashes/lists into contiguous byte arrays (`listpack`) to eliminate per-element pointer and allocator overhead—the exact same principle Cloudflare applied in Rust using `Box<[u8]>` and a reusable scratchspace.
- **Peer Comparison in This Repo:** Compare with **OpenAI's Scaling Online Storage Part II** ([`08-openai/02-scaling-online-storage-one-billion-users-part-2.md`](../08-openai/02-scaling-online-storage-one-billion-users-part-2.md)) and **GitHub's Sharded Replicated Redis Rate Limiter** ([`01-github/02-sharded-replicated-redis-rate-limiter.md`](../01-github/02-sharded-replicated-redis-rate-limiter.md)), which scale cache *horizontally* across clusters, whereas Cloudflare demonstrates *vertical memory-density engineering* where every saved byte unlocks >250 GB fleet-wide and improves CPU cache locality simultaneously.

## 4. Core Concepts Explained

### Concept 1: Container Capacity vs. Immutable Slices (`Vec<T>` vs. `Box<[T]>`)
- **Mechanics:** A dynamic array (`Vec<T>`, `std::vector`, Go slice) stores `(pointer, length, capacity)`—24 bytes on 64-bit systems—and doubles capacity when growing, leaving unused heap slots. An immutable boxed slice (`Box<[T]>`) stores only `(pointer, length)` (16 bytes) and allocates the exact element count.
- **Invariants:** Once created, elements cannot be pushed or popped without reallocating a new slice—making it ideal for read-heavy cache entries written once and evicted whole.
- **Failure Modes:** Calling `.into_boxed_slice()` directly from a `Vec` that over-allocated can still leave allocator slack if shrinking fails to reallocate; copying from a reusable scratchspace into an exact `Box<[T]>` guarantees tight packing.
- **When to Use:** In-memory caches, static ASTs/configs, or immutable network payloads stored by the millions/billions.

### Concept 2: Sum-Type Enum Sizing & Tag/Padding Inflation
- **Mechanics:** In Rust (and C/C++ `std::variant`/`union`), an `enum` allocates `max(sizeof(variant)) + discriminant_tag + alignment_padding` for *every* instance, regardless of which variant is active. One rare 136-byte `NAPTR` variant forces every common 4-byte `A` record to consume 144 bytes.
- **Invariants:** Boxing rare large variants shrinks the stack/inline size to `pointer + tag`, or switching to length-prefixed packed bytes removes per-element fixed framing altogether.
- **Failure Modes:** Over-boxing common variants trades inline waste for heap pointer chasing and allocator bin rounding (`jemalloc` size classes).
- **When to Use:** Whenever a hot collection holds polymorphic records with a skewed size distribution (80%+ tiny variants, rare huge variants).

### Concept 3: Struct Alignment, Padding, and Bitpacking
- **Mechanics:** CPUs require fields to be aligned to multiples of their size (e.g., 8-byte pointers on 8-byte boundaries). Scattering `bool` or `u8` fields between 8-byte pointers causes compilers to insert invisible padding bytes and round total struct size up to the largest alignment. Grouping small integers (`u16` offsets) and packing booleans into a bitflag lets the compiler eliminate entire 8-byte alignment words.
- **Invariants:** Always measure `std::mem::size_of::<T>()` in unit tests when tuning hot structs; field ordering matters unless using `#[repr(Rust)]` (which reorders fields automatically, though padding still occurs if small fields cannot fill a word).
- **Failure Modes:** Adding a single `bool` or `u64` to a densely packed struct can silently jump its size by 8 bytes across 250 billion entries (2 TB!).
- **When to Use:** High-cardinality in-memory indexes, caches, and packet/frame metadata tables.

### Concept 4: Memory Locality vs. Allocator Overhead (`jemalloc` & Cache Lines)
- **Mechanics:** Modern CPUs fetch RAM in 64-byte cache lines; following scattered heap pointers triggers costly cache misses (tens of nanoseconds each), while `jemalloc` rounds small allocations into fixed size-class bins. Packing variable-length records into one contiguous `Box<[u8]>` keeps the entire cache entry in 1–2 cache lines and cuts allocator calls from $N+1$ to $1$.
- **Invariants:** Works best when sub-items per entry are small (1–4 records in DNS) so sequential scanning of the packed buffer fits entirely in L1/L2 CPU cache.
- **Failure Modes:** If an entry holds thousands of records, sequential scanning of a flat length-prefixed buffer becomes $O(N)$—requiring an explicit offset index.
- **When to Use:** Read-heavy caches storing small variable-length record collections.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Designing an in-memory cache (DNS, CDN edge cache, feature store), capacity estimation exercises where memory is the bottleneck, or latency/cost optimization discussions for high-cardinality key-value stores.
- **30-Second Pitch:** *"At Cloudflare's 1.1.1.1 scale—250 billion cached DNS entries—every single byte wasted per entry costs 250 GB of RAM across the fleet. Instead of buying more RAM, Cloudflare applied five Rust memory-layout optimizations: replacing `Vec`/`String` with immutable `Box<[T]>`/`Box<str>`, collapsing three section lists into one buffer with `u16` offsets, eliding the record owner when it equals the query domain, replacing a 144-byte padded enum with a packed wire-byte `Box<[u8]>` buffer, and allocating via a reusable scratchspace. That cut per-entry memory 56% (953 B to 420 B), freed ~100 TB of RAM, AND made lookups 19% faster and inserts 43% faster due to CPU cache locality."*
- **Key Metrics to Cite:** >250 billion cache entries; 1 byte/entry = >250 GB fleet RAM; 953 B -> 420 B (-56% per-entry footprint); 1.1 KB -> 461 B allocations (-58%); ~100 TB RAM freed (~130 Gen 13 servers); +43% insert throughput (625k -> 893k/s); -19% lookup latency (828 ns -> 670 ns); production p99 memory 9.3 GB -> 5.3 GB (-43%).

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Usually compressing or packing data in memory makes reads slower due to CPU unpacking. Why did Cloudflare's cache get 19% faster on lookups and 43% faster on inserts?*
   **A:** Two reasons: (1) **CPU cache locality and fewer allocator calls**—replacing scattered boxed heap allocations with a single contiguous `Box<[u8]>` cut pointer chasing and `malloc`/`free` traffic (plus the reusable scratchspace eliminated shrink reallocations, boosting inserts 13%+); and (2) **skipping re-serialization**—storing `A`, `AAAA`, `TXT`, and DNSSEC records in wire-format bytes lets the lookup path `memcpy` them straight into the response packet instead of serializing Rust structs field by field.
2. **Q:** *Why didn't Cloudflare just cache the entire serialized DNS response packet as a raw `Vec<u8>` keyed by the query?*
   **A:** Because DNS responses vary slightly per client—notably DNSSEC records are included only when the client sets the `DO` (DNSSEC OK) flag, and header IDs/compression offsets depend on the response. Caching the full wire packet would either double memory (separate DNSSEC vs. non-DNSSEC entries) or force full packet re-parsing on every lookup. Keeping structured entry metadata plus per-record wire payloads avoids both.
3. **Q:** *How does EDNS Client Subnet (ECS) change cache sizing math, and why did these optimizations help ECS-heavy PoPs most?*
   **A:** With ECS, authoritative servers return different answers depending on the client's IP subnet, so a single domain generates many distinct `CacheKey`s instead of one. That multiplies both entry count and memory per domain—making a 56% per-entry footprint reduction free dramatically more RAM in ECS-heavy data centers.
4. **Q:** *What is the hidden trap of a Rust/C++ `enum` or tagged union in a high-cardinality cache?*
   **A:** Every instance of an enum is padded to the size of its *largest* variant. Even though `A` (4 bytes) and `AAAA` (16 bytes) are >80% of DNS records, a single 136-byte `NAPTR` variant made every `RecordData` 144 bytes—wasting >120 bytes per common record.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why does replacing `Vec<T>` with `Box<[T]>` save memory even if the vector only holds 5 elements?
   **Answer / Rubric:** `Box<[T]>` drops the 8-byte `capacity` field from the struct (saving 64 bytes across 8 fields per entry) AND eliminates spare over-allocated heap slots reserved for growth—saving >15 TB across >250B entries.
2. **Prompt / Front:** How can Cloudflare drop the `owner` domain name from most cached DNS records without losing correctness?
   **Answer / Rubric:** Store `owner: Option<Box<Name>>`. For most queries, every record's owner equals the queried `qname` in `CacheKey`, so `owner` is `None` (0 heap bytes) and is restored from `CacheKey` on read; `Some(Box<Name>)` is stored only when owners differ (e.g., behind a `CNAME`).
3. **Prompt / Front:** What happened when Cloudflare tried boxing large `RecordData` enum variants (`Box<Txt>`, `Box<Naptr>`) before switching to wire-format `Box<[u8]>`?
   **Answer / Rubric:** Boxing saved inline enum padding (120 B on `A`/`AAAA`) but added **per-record heap allocations** (incurring `jemalloc` size-class rounding waste) and **poor CPU cache locality** (pointer chasing across scattered heap regions). Packing records into a single contiguous `Box<[u8]>` eliminated both.

### Small-Scale & Side-Project Adaptation
- **Profile Before Micro-Optimizing:** Don't hand-pack bytes for a cache holding 100,000 entries (100 bytes saved = 10 MB). Only pursue layout packing when RAM is a top-3 cloud bill driver or your working set exceeds L3 cache / single-node DRAM limits.
- **Easy High-ROI Wins in Any Language (Rust, Go, Java, Python):**
  1. **Use Fixed/Compact Types:** In Rust use `Box<[T]>`, `Box<str>`, `SmallVec`, or `CompactString`; in Go avoid pointers to tiny primitives inside slices/maps (GC scan + heap overhead) and pack booleans into `uint8` bitmasks; in Python use `__slots__` or `array`/`struct` buffers instead of per-item `dict`s.
  2. **Deduplicate Key Prefixes / Shared Strings:** Never store the map key redundantly inside the map value (just like Cloudflare eliding `owner == qname`).
  3. **Write a Custom Allocation Counter in Benchmarks:** Wrapping your allocator or tracking `sizeof` + allocation count per entry in a benchmark test suite prevents accidental struct-padding regressions in CI.
