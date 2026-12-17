# When "idle" isn't idle: how a Linux kernel optimization became a QUIC bug

- **Company:** Cloudflare
- **Blog Index:** https://blog.cloudflare.com/
- **Primary Source Article:** [When "idle" isn't idle: how a Linux kernel optimization became a QUIC bug](https://blog.cloudflare.com/quic-death-spiral-fix/)
- **Published:** 2026-05-12
- **Themes:** Networking / Edge / Service Mesh, Reliability / Resilience / Migrations
- **Scale / Domain:** `quiche` (Cloudflare's open-source Rust QUIC & HTTP/3 stack on the critical path for Cloudflare's edge traffic); ingress proxy test repro: 10 MB HTTP/3 download at 10 ms RTT with 30% injected loss for 2s failing ~61% of runs (>10s timeout) with 999 state oscillations in ~6.7s at minimum `cwnd` (2,700 bytes / 2 packets)

## 1. The Problem & Trigger ("Why did they change?")

### Context & Scale
Cloudflare's open-source Rust QUIC/HTTP/3 implementation, **`quiche`**, powers a large share of edge HTTP/3 traffic and uses **CUBIC** (RFC 9438) as its default congestion controller. Like TCP CUBIC, `quiche`'s CUBIC implementation adjusts the congestion window (`cwnd`) by growing it when packets succeed and backing off when loss occurs, anchoring its cubic growth curve $W_{\text{cubic}}(\Delta t)$ to an epoch timestamp (`congestion_recovery_start_time` / `epoch_start`).

### Bottlenecks & Failure Modes
1. **61% Integration Test Failure Rate After Heavy Early Loss:** In Cloudflare's ingress proxy integration pipeline, a 10 MB HTTP/3 download over localhost (`RTT = 10 ms`, 30% packet loss injected for the first 2 seconds, then 0% loss, 10s timeout vs. expected 4–5s completion) failed roughly **60–61% of the time**. Meanwhile, running the exact same test with **Reno** passed 100% of the time.
2. **Permanent `cwnd` Pinning at Minimum Floor (`2,700 bytes`):** `qlog` instrumentation showed that even after packet loss dropped to 0% at $T=2\text{ s}$, `bytes_in_flight` remained flatlined at the minimum floor of **2,700 bytes (two full-size packets)**.
3. **999 State Oscillations in ~6.7 Seconds (~14 ms Period):** CUBIC flipped rapidly between **congestion avoidance** and **recovery**—recording **999 transitions in ~6.7 seconds**, roughly once every **~14 ms** (matching the connection's RTT + ACK processing cycle).
4. **Invisibility in Normal Monitoring:** The bug never surfaced in steady-state throughput dashboards or static code review because it requires three simultaneous preconditions: (a) a real loss event that sets `congestion_recovery_start_time`, (b) exiting slow start into congestion avoidance, and (c) `cwnd` collapsing all the way down to the two-packet minimum floor.

### Trigger for Change
Although the bug only appeared after severe early congestion collapse, recovery after collapse is precisely the regime a congestion controller must guarantee. Repeated flaky failures in Cloudflare's ingress proxy test suite triggered a deep `qlog` root-cause investigation into `quiche`'s 2020 port of Linux TCP CUBIC's idle-epoch adjustment.

## 2. The Solution & Architecture ("What did they introduce?")

### Core Components & Patterns
The root cause traced back to a **2017 Linux TCP CUBIC optimization** ported into `quiche` in 2020 (ironically missing a follow-up Linux kernel patch made a week later):

1. **The Ported Optimization (and Its Hidden Flaw):** In 2017, Linux fixed an RFC 9438 §4.2-12 issue where an idle application accumulated a huge `now - epoch_start`, causing CUBIC to explode `cwnd` upon resuming. Linux's fix shifted `epoch_start` forward by the idle duration (`now - last_sent_time`). In user-space `quiche` (which lacks the kernel's `CA_EVENT_TX_START` hook), the 2020 port ran inside `on_packet_sent()` whenever `bytes_in_flight == 0`, adding `delta = now - self.last_sent_time` to `self.congestion_recovery_start_time`.
2. **Why `bytes_in_flight == 0` Triggered a "Death Spiral" at Minimum `cwnd`:**
   - At `cwnd = 2 packets` (`2,700 bytes`), the server sends its entire 2-packet window and waits 1 RTT (~14 ms).
   - When the client's ACK arrives, both packets are acknowledged, so **`bytes_in_flight` drops to 0** right before the server sends the next 2-packet burst.
   - `on_packet_sent()` sees `bytes_in_flight == 0` and misclassifies a **congestion-limited** pipe draining over 1 RTT as an **application-idle** period!
   - Worse, `now - last_sent_time` measures the entire **~14 ms RTT** (not the near-zero microseconds between ACK arrival and next send), pushing `congestion_recovery_start_time` forward—often **into the future** relative to the ACK timestamp.
   - Because `in_congestion_recovery()` returns `true` whenever a packet's timestamp is $\le$ `congestion_recovery_start_time`, CUBIC skips `cwnd` growth on every single RTT cycle, locking `cwnd` at 2 packets until random scheduler jitter finally breaks the `<=` boundary.
3. **The Fix — Tracking `last_ack_time`:** Cloudflare added `last_ack_time` to CUBIC state (updated when ACKs arrive) and computed idle start in `on_packet_sent()` as:
   - `let idle_start = cmp::max(cubic.last_ack_time, cubic.last_sent_time);`
   - Only if `idle_start < now`, shift `congestion_recovery_start_time += (now - idle_start)`.
   Because `last_ack_time` marks when `bytes_in_flight` actually hit zero, the true idle gap between ACK arrival and immediate next send is ~0 ms (instead of 14 ms RTT), keeping `congestion_recovery_start_time` behind `now` so recovery exits cleanly and `cwnd` climbs the CUBIC curve. Meanwhile, for genuinely idle connections, `last_ack_time` is far in the past, preserving the full RFC 9438 idle-epoch shift.

### Data Flow & Lifecycle
1. **Before Fix (Death Spiral Loop at `cwnd = 2 packets`):**
   - Server sends 2 packets at $t_0$ (`last_sent_time = t_0`).
   - 1 RTT later (~14 ms), client ACKs both packets -> `bytes_in_flight` drops to `0`, server exits recovery (`recovery_start = t_ack`).
   - Server immediately sends next 2 packets at $t_{\text{send}}$ -> sees `bytes_in_flight == 0` -> computes `delta = t_send - t_0` (~14 ms RTT) -> sets `recovery_start = t_ack + 14ms` (into the future!).
   - Next ACK sees packets sent before `recovery_start` -> `in_congestion_recovery()` is `true` -> `cwnd` growth is suppressed -> pipe drains to `0` again -> repeat 999 times.
2. **After Fix (`idle_start = max(last_ack_time, last_sent_time)`):**
   - When ACKs drain `bytes_in_flight` to `0` at $t_{\text{ack}}$, `last_ack_time = t_ack`.
   - Immediate next send at $t_{\text{send}}$ computes `delta = t_send - max(t_ack, t_0) ≈ 0` -> `recovery_start` barely moves -> subsequent sends lie **ahead** of `recovery_start` -> CUBIC stays in congestion avoidance and grows `cwnd` normally, finishing the 10 MB download in ~4–5 seconds (100% test pass rate).

### Before vs. After Comparison
| Dimension | Before (Legacy `quiche` CUBIC Idle Check) | After (Fixed `quiche` CUBIC with `last_ack_time`) |
|---|---|---|
| **Idle Period Baseline** | `now - last_sent_time` (measures full RTT when `cwnd` drains per round trip) | `now - max(last_ack_time, last_sent_time)` (measures true post-ACK app gap) |
| **Classification of `bytes_in_flight == 0`** | Treats congestion-limited RTT drainage as application idleness | Distinguishes genuine app idleness from ACK-clocked pipe drainage |
| **Recovery Boundary Behavior** | Advances `congestion_recovery_start_time` by ~14 ms/RTT into the future | Keeps `congestion_recovery_start_time` stationary behind current send time |
| **Congestion State & `cwnd`** | 999 avoidance/recovery oscillations in ~6.7s; `cwnd` pinned at 2,700 B (2 packets) | Clean transition to congestion avoidance; `cwnd` ramps up the CUBIC growth curve |
| **10 MB HTTP/3 Test (30% 2s loss)** | ~61% failure rate (>10s timeout) | **100% pass rate** (~4–5s completion, fully saturating link buffer) |

### Architecture & Interaction Diagram
```mermaid
flowchart TD
    S["1. Server Sends Minimum cwnd Burst<br/>(2 Packets / 2700 B at t_send)"] -->|"1 RTT (~14 ms)"| ACK["2. Client ACKs Both Packets<br/>(bytes_in_flight drops to 0)"]
    ACK -->|"Immediate Next Send"| CHK{"3. Buggy vs. Fixed<br/>Idle Delta Check"}

    CHK -->|"Before: delta = now - last_sent_time<br/>(Inflated by ~14 ms RTT)"| BUG["4a. recovery_start Pushed Into Future<br/>(t_ack + 14 ms)"]
    BUG -->|"in_congestion_recovery() == true"| PIN["5a. Skip cwnd Growth<br/>(Pinned at 2 Packets, 999 Oscillations)"]
    PIN --> S

    CHK -->|"After: delta = now - max(last_ack_time, last_sent_time)<br/>(True Gap ~0 ms)"| FIX["4b. recovery_start Stays in Past<br/>(Next Send Ahead of Boundary)"]
    FIX -->|"in_congestion_recovery() == false"| GROW["5b. Grow cwnd Along CUBIC Curve<br/>(100% Test Pass in 4-5s)"]
```

```mermaid
sequenceDiagram
    participant Server as "quiche Server (CUBIC)"
    participant Net as "Network (10ms RTT)"
    participant Client as "HTTP/3 Client"

    Note over Server,Client: "Precondition: Heavy loss collapsed cwnd to 2700 B (2 packets)"
    Server->>Net: "Send Pkt 1 & Pkt 2 (last_sent_time = t0)"
    Net->>Client: "Deliver 2 packets (loss now 0%)"
    Client-->>Server: "ACK Pkt 1 & Pkt 2 at t_ack (~14ms later)"
    Note over Server: "bytes_in_flight hits 0, update last_ack_time = t_ack"
    alt "Before Fix (last_sent_time only)"
        Server->>Server: "delta = t_send - t0 (~14ms) -> recovery_start pushed into future"
        Server->>Net: "Send next 2 packets (treated as in_recovery -> NO cwnd growth)"
    else "After Fix (max(last_ack_time, last_sent_time))"
        Server->>Server: "delta = t_send - t_ack (~0ms) -> recovery_start stays behind t_send"
        Server->>Net: "Send next packets -> exit recovery & grow cwnd normally"
    end
```

## 3. Why This Choice & Trade-offs ("Why this over alternatives?")

### Alternatives Considered & Why Rejected
1. **Simply Clamping `congestion_recovery_start_time <= now` (Mimicking Linux Kernel's Follow-Up Patch Alone):** In 2017, Linux added a follow-up patch (`tcp_cubic: do not set epoch_start in the future`) noting that tracking idle time at `bictcp_cwnd_event` was imprecise relative to ACK time, and clamped `epoch_start` rather than adding another state variable. While clamping prevents pushing `recovery_start` strictly into the future, measuring from `last_ack_time` in `quiche` directly fixes the root misclassification (not just the overflow symptom) with only 3 lines of code and one `last_ack_time` field.
2. **Switching Default Congestion Control Away from CUBIC (e.g., to Reno):** Reno passed the test 100% because it lacks CUBIC's time-parameterized epoch-shift logic, but Reno grows much more slowly on high-BDP (bandwidth-delay product) paths—making it unsuitable as the general-purpose Internet default. (Cloudflare separately experiments with BBRv3 in `quiche`'s modular CCA framework, while keeping RFC 9438 CUBIC solid.)
3. **Ignoring or Raising the Integration Test Timeout:** Rejected because the test revealed a genuine protocol state-machine livelock where connections stalled indefinitely at 2 packets/RTT after transient heavy packet loss (e.g., a user walking briefly through a dead Wi-Fi/cellular zone).

### Downsides & Operational Costs Accepted
- **One Additional Per-Connection Timestamp (`last_ack_time`):** CUBIC state grows by one `Option<Instant>` field updated on every ACK packet—negligible per-connection memory/CPU cost in user space, unlike the Linux kernel's tighter `struct tcp_sock` byte budget in 2017.
- **Assumption That ACK Processing Approximates `bytes_in_flight == 0`:** As noted in the code comment, `last_ack_time` *approximates* when `bytes_in_flight` hit zero; if packets are declared lost via PTO/loss-detection timer without an incoming ACK, `last_sent_time` still bounds `idle_start` via `cmp::max`.
- **Reliance on Synthetic Chaos/Loss-Recovery Testing:** This class of minimum-`cwnd` state-machine bug cannot be caught by unit tests of happy-path growth or steady-state dashboards; teams must maintain heavy-loss-then-recovery integration tests and `qlog` visualization tooling.

### Industry & Cross-Company Comparison
- **Industry Standard (Linux Kernel TCP CUBIC / RFC 9438 / BBRv3):** Linux TCP avoided the permanent trap by shipping a follow-up patch a week after the 2017 idle fix (`do not set epoch_start in the future`), whereas `quiche` in 2020 ported only the first patch into user space where `CA_EVENT_TX_START` didn't exist—showing how subtle semantic mismatches arise when porting kernel C algorithms to user-space QUIC stacks (like `quiche`, `msquic`, `lsquic`, `picoquic`).
- **Peer Comparison in This Repo:** Compare with **Meta's MetaRoCE** ([`05-meta/01-metaroce-rdma-transport-ai-ethernet.md`](../05-meta/01-metaroce-rdma-transport-ai-ethernet.md)), which designs congestion control cleanly from scratch for lossy Ethernet using per-path windows and receiver hints; and **GitHub's GLB Director** ([`01-github/03-glb-director-load-balancer.md`](../01-github/03-glb-director-load-balancer.md)) / **Stripe's Custom Data-Plane Proxy** ([`04-stripe/02-building-high-performance-data-plane-proxy.md`](../04-stripe/02-building-high-performance-data-plane-proxy.md)), illustrating deep edge/proxy transport engineering.

## 4. Core Concepts Explained

### Concept 1: Congestion Window (`cwnd`), `bytes_in_flight`, and the ACK Clock
- **Mechanics:** `cwnd` is the sender's cap on unacknowledged bytes allowed on the wire (`bytes_in_flight <= cwnd`). Once the pipe is full, the sender operates on an **ACK clock**: each returning ACK lowers `bytes_in_flight`, freeing space to transmit the next burst.
- **Invariants:** At large `cwnd` (many packets in flight), ACKs trickle back continuously so `bytes_in_flight` rarely hits `0`. At minimum `cwnd` (2 packets), one RTT's ACKs drain `bytes_in_flight` to `0` every single round trip even when the sender is backlogged!
- **Failure Modes:** Any heuristic using `bytes_in_flight == 0` as a proxy for "application is idle" breaks down when `cwnd` collapses to 1–2 packets.
- **When to Use:** Understanding transport pacing, HTTP/3 performance debugging, and diagnosing why slow-link connections fail to ramp back up.

### Concept 2: CUBIC Growth Epoch & RFC 9438 App-Limited Exclusion
- **Mechanics:** Unlike Reno (which adds ~1 MSS per RTT linearly), CUBIC sets its target window using a cubic function of elapsed wall-clock time since the last loss event: $W_{\text{cubic}}(\Delta t)$ where $\Delta t = \text{now} - \text{epoch\_start}$. If an app stops sending for 30 seconds and resumes, an unadjusted $\Delta t = 30\text{ s}$ causes CUBIC to jump `cwnd` violently.
- **Invariants:** Shifting `epoch_start` forward by the *true idle duration* slides the cubic curve in time without changing its shape or causing a burst spike.
- **Failure Modes:** Overestimating the idle duration shifts `epoch_start` (or `congestion_recovery_start_time`) into the future, freezing growth or causing arithmetic/comparison bugs.
- **When to Use:** Implementing or auditing time-parameterized congestion control algorithms (CUBIC, HyStart++) in user-space QUIC/custom UDP transports.

### Concept 3: Congestion Recovery vs. Congestion Avoidance State Machine
- **Mechanics:** When packet loss occurs, a CCA enters **Recovery** (halving/reducing `cwnd` once per loss episode and recording `congestion_recovery_start_time`). Packets already in flight before `recovery_start` do not trigger repeated `cwnd` cuts, and `cwnd` does not grow until newly sent packets (sent *after* `recovery_start`) are acknowledged, transitioning back to **Congestion Avoidance**.
- **Invariants:** `congestion_recovery_start_time` must remain anchored to the past loss/ACK moment so new transmissions advance past it and exit recovery cleanly within ~1 RTT.
- **Failure Modes:** Shifting `congestion_recovery_start_time` forward every RTT keeps `in_congestion_recovery()` perpetually `true`—creating a zero-growth livelock ("death spiral").
- **When to Use:** Debugging stalled transfers after transient wireless loss or router microbursts.

### Concept 4: `qlog` Observability for Corner-Case Transport Debugging
- **Mechanics:** `qlog` is a standardized structured event-logging format for QUIC/HTTP/3 capturing per-packet sends, ACKs, losses, `cwnd`, `bytes_in_flight`, and CCA state transitions at microsecond resolution.
- **Invariants:** Aggregate throughput dashboards average away single-flow tail stalls; structured per-connection telemetry (`qlog`) reveals state-machine oscillations (like 999 transitions in 6.7s) immediately.
- **Failure Modes:** Enabling full `qlog` unconditionally in production adds disk/CPU overhead—use targeted sampling or integration-test capture.
- **When to Use:** Diagnosing transport tail latency, flaky E2E proxy tests, and QUIC/TCP interoperability bugs.

## 5. Interview Angle & Study Material

### How to Frame This in a System Design Interview
- **When to Bring This Up:** Debugging elusive production/tail-latency bugs, designing user-space networking/HTTP/3 proxies, discussing why porting kernel logic to user space has subtle hazards, or designing chaos/fault-injection testing pipelines.
- **30-Second Pitch:** *"Cloudflare hit a fascinating QUIC bug where HTTP/3 downloads failed 61% of the time after 2 seconds of heavy packet loss—locking `cwnd` at 2 packets with 999 recovery/avoidance oscillations in 6.7 seconds. They had ported a Linux TCP CUBIC idle-epoch fix into `quiche`, checking `bytes_in_flight == 0` on packet send and shifting recovery start by `now - last_sent_time`. At minimum `cwnd` (2 packets), every single RTT drains `bytes_in_flight` to 0—so CUBIC mistook congestion-limited RTT pacing for app idleness, added a full 14 ms RTT into the future every cycle, and trapped itself in recovery forever. Tracking `last_ack_time` and measuring idle from `max(last_ack_time, last_sent_time)` restored 100% pass rates in three lines of code."*
- **Key Metrics to Cite:** ~61% test failure rate (10 MB HTTP/3, 10 ms RTT, 30% loss for 2s, 10s timeout); 999 state transitions in ~6.7s (~14 ms period); `cwnd` pinned at 2,700 bytes (2 packets); 100% pass rate restored (~4–5s completion) with ~3 lines of code.

### Common Interviewer Follow-Up Questions & Answers
1. **Q:** *Why did the bug only show up at minimum `cwnd` (after heavy packet loss) and NOT at connection start or at normal high speeds?*
   **A:** Two reasons: (1) At connection start, the connection is in **Slow Start**, where `congestion_recovery_start_time` is `None` (no prior loss), so the buggy idle-shift branch doesn't run; (2) At high speeds (`cwnd >> 2`), pipelined ACKs arrive before the whole window drains, so `bytes_in_flight` rarely drops to `0` while backlogged. The trap requires all three conditions simultaneously: a real loss event setting `recovery_start`, exiting slow start into congestion avoidance, and `cwnd` collapsing to the 2-packet minimum where every RTT drains the pipe to `0`.
2. **Q:** *Why did `now - last_sent_time` push `congestion_recovery_start_time` into the future instead of just keeping it constant?*
   **A:** When the ACK arrives at $t_{\text{ack}}$, CUBIC updates `recovery_start` to $t_{\text{ack}}$ (which is roughly $t_{\text{send\_prev}} + \text{RTT}$). Immediately afterward, the server sends the next 2-packet burst and computes `delta = t_send - last_sent_time ≈ RTT`. Adding another full `RTT` onto `recovery_start` pushes it to $t_{\text{ack}} + \text{RTT}$—an entire round trip *ahead* of the current wall-clock time!
3. **Q:** *Why did Cloudflare compare CUBIC against Reno during root-causing?*
   **A:** Running the identical fault-injection test with Reno gave a **100% pass rate** (~5s completion), immediately isolating the bug out of the entire HTTP/3 proxy, packet scheduler, and loss-recovery stack down to CUBIC's specific state machine (`cubic.rs`). Differential testing across pluggable implementations is one of the fastest ways to narrow transport bugs.
4. **Q:** *How does `max(last_ack_time, last_sent_time)` still handle genuinely idle applications correctly?*
   **A:** If an application actually goes idle for 5 seconds after receiving all ACKs, `last_ack_time` and `last_sent_time` are both ~5 seconds in the past, so `now - max(last_ack_time, last_sent_time)` accurately captures the 5-second idle gap and shifts the CUBIC curve smoothly as RFC 9438 intends. Only when a send happens microseconds after an ACK drains the pipe does `last_ack_time` clamp `delta` to ~0.

### Study Flashcards & Quiz Prompts
1. **Prompt / Front:** Why is `bytes_in_flight == 0` an unreliable indicator of "application idleness" in a congestion controller?
   **Answer / Rubric:** When `cwnd` collapses to its minimum (2 packets / 2,700 bytes), each RTT's ACKs drain all in-flight bytes to `0` before the server sends the next 2-packet burst—making a **congestion-limited** ACK-clocked flow look identical to an idle flow unless you measure time since the draining **ACK** (`last_ack_time`).
2. **Prompt / Front:** What are the three simultaneous preconditions required to trigger `quiche`'s CUBIC death spiral?
   **Answer / Rubric:** (1) A real packet-loss event that sets `congestion_recovery_start_time`; (2) Exiting slow start into **congestion avoidance** (where the CUBIC curve and recovery boundary govern growth); and (3) `cwnd` collapsing to its **2-packet minimum floor** so `bytes_in_flight` hits `0` every RTT.
3. **Prompt / Front:** What is the exact one-line logical fix Cloudflare applied in `quiche/cubic.rs`?
   **Answer / Rubric:** Track `last_ack_time` on ACK arrival and compute `idle_start = cmp::max(cubic.last_ack_time, cubic.last_sent_time)` instead of using `last_sent_time` alone when shifting `congestion_recovery_start_time`.

### Small-Scale & Side-Project Adaptation
- **Don't Roll Your Own Congestion Control:** Use battle-tested libraries (`quiche`, `quinn`, `msquic`, or Linux kernel TCP/BBR) rather than custom UDP reliability/congestion logic.
- **Practical Testing & Debugging Habits to Copy Today:**
  1. **Test Collapse + Recovery, Not Just Steady State:** In your CI network/chaos tests (using Linux `tc netem` or Toxiproxy), inject a burst of 20–30% packet loss for 2 seconds followed by 0% loss, and assert that throughput recovers within normal bounds rather than testing only constant 0% or 1% loss.
  2. **Use Differential Baselines:** Keep a reference toggle (e.g., Reno vs. CUBIC, or HTTP/2 vs. HTTP/3) in integration tests so you can isolate protocol-specific regressions in minutes.
  3. **Capture Structured Event Logs (`qlog` / OpenTelemetry Spans) on Flaky Failure:** A flaky 60%-pass E2E test is almost never "random"—record state transitions (`cwnd`, queue depth, retry state) on test failure so you can see periodic oscillations immediately.
