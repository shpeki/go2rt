# go2rtc Java Rewrite — Design Spec (MVP-1)

**Status:** Draft for user review.
**Date:** 2026-05-15.
**Scope:** This spec covers **MVP-1 only** — the architectural tracer bullet that proves the cluster model, per-pod pipeline, and failover behavior. MVP-2 (audio transcoding + ABR) is sketched at the end and will be specced separately. Subsequent phases (WebRTC, RTMP, ONVIF, vendor modules) are out of scope.

---

## 1. Goals and non-goals

### Goal

Build a Java reimplementation of go2rtc, designed from day one for multi-instance Kubernetes deployment. The long-term aim is full replacement of the Go binary across all use cases. This spec lands the first runnable slice.

### Non-goals (for MVP-1)

- API or config compatibility with the existing go2rtc binary. **Fresh start.**
- Feature parity with go2rtc. The first slice covers one input protocol (RTSP) and one output format (HLS).
- WebRTC, RTMP, ONVIF, HomeKit, vendor cams, hardware capture, transcoding (other than the FFmpeg subprocess escape hatch in later phases).
- Single-process deployment as a primary target. We design for clustered K8s; single-process is a degenerate config of the same code.
- UDP RTP transport. TCP-interleaved only for MVP-1.

### Production target (informs every decision below)

- ~1000+ cameras across multiple sites, accessed over WAN/VPN.
- ~1000+ concurrent viewers, **1:1 with cameras** (each camera has at most one viewer at any time, but streams are always-on so connection is instant).
- Two stream variants per camera in production (low + high) — MVP-1 implements one variant; ABR ships in MVP-2.
- Audio transcoding required in production (G.711 → AAC) — MVP-1 passes audio through unchanged; transcoding ships in MVP-2.
- Multi-pod K8s deployment with sub-5-second failover.

---

## 2. Approach

**Tracer-bullet vertical slice.** Build the minimum end-to-end path through every architectural layer (sockets → RTSP → codec negotiation → MPEG-TS muxing → HLS playlist → HTTP), wired through a real K8s cluster with leases and ingress consistent-hashing. Once packets flow end-to-end through the cluster, generalize each piece in subsequent phases.

This approach was chosen over (a) bottom-up "core types first" and (b) top-down "HTTP API scaffolding first" because it forces every layer to integrate early, exposing impedance mismatches between Java/Netty idioms and Go/Pion idioms while iteration cycles are still short.

---

## 3. Technology stack

| Layer | Choice | Rationale |
|---|---|---|
| Language | Java 21 (LTS) | Virtual threads (Loom) give us Go's goroutine ergonomics. `--release 21` everywhere. |
| Build | Gradle multi-project, Kotlin DSL | Best multi-module ergonomics; Kotlin DSL is upstream default. |
| HTTP server | Helidon Níma 4.x | Loom-native (virtual-thread-per-request), lean, no reactive complexity. |
| Socket I/O | Netty 4.x | Mature, the only realistic choice for raw RTSP/RTP framing. |
| K8s client | fabric8 Kubernetes Client | Full-featured, no JNI, ships informers. |
| Config | SnakeYAML + Jackson | Standard JVM stack; `${VAR}` substitution via env. |
| Logging | SLF4J + Logback | Per-module levels via config. |
| Tests | JUnit 5 + AssertJ + Testcontainers + ArchUnit | Industry standard. |
| Coverage | JaCoCo | 80% gate on `core/runtime/parsers/` (no gate elsewhere). |
| Container muxing | Hand-port `pkg/mpegts` (MVP-1); add `mp4parser` for fMP4 in MVP-2 | Hybrid: hand-port simple bits, use libraries for big bits. |
| Audio transcoding (MVP-2) | JavaCV / Bytedeco `libavcodec` (JNI) | Only option that scales to 1000+ in-process audio transcodes. |

---

## 4. Module layout

Gradle multi-project. Eight functional modules plus an `app` shell.

```
go2rtc-java/
├── buildSrc/             shared build conventions
├── core/                 Producer / Consumer / Media / Codec / Receiver /
│                         Sender / Packet / Listener — pure types, no I/O
├── runtime/              Stream orchestrator, codec negotiation, lazy
│                         producer dial, reconnect, module registry
├── parsers/              bitstream parsers: RTP, H.264 NAL, H.265 NAL,
│                         AAC ADTS, OPUS
├── containers/           MPEG-TS muxer (hand-port). fMP4 in MVP-2.
├── module-rtsp/          RTSP client Producer (Netty pipeline, TCP-interleaved)
├── module-hls/           HLS Consumer + HTTP routes
├── http/                 Helidon Níma HTTP server + WS endpoint,
│                         module-route registry
├── config/               YAML loader, env-var substitution, redaction
├── cluster/              K8s Lease-based shard manager (only present in
│                         clustered mode; stub in single-process mode)
└── app/                  main(), wiring, fat-jar assembly
```

Dependency graph (compile-time enforced via ArchUnit):

```
                  app
                   ▼
   ┌──────────┬────┴────┬──────────┐
   │          │         │          │
module-rtsp module-hls cluster   http
   │          │         │          │
   └──────┬───┴────┬────┴──────────┘
          ▼        ▼
       runtime  containers
          │        │
          ▼        ▼
        core    parsers
```

Package prefix `io.go2rtc.*` (placeholder; renamable later by find-and-replace).

---

## 5. Core types (`core/`)

### Value types (records)

```java
public record Media(Kind kind, Direction direction, List<Codec> codecs, String id) {
    public enum Kind { VIDEO, AUDIO }
    public enum Direction { SENDONLY, RECVONLY, SENDRECV }
}

public record Codec(String name, int clockRate, int channels,
                    String fmtpLine, int payloadType) {
    public boolean matches(Codec other);     // wildcard-aware: 0/null = "any"
}
```

### Behavior types (interfaces)

```java
public interface Producer extends AutoCloseable {
    List<Media> getMedias();
    Receiver getTrack(Media media, Codec codec) throws ProducerException;
    void run();                              // blocking I/O loop (Go's Start())
    @Override void close();                  // Go's Stop()
}

public interface Consumer extends AutoCloseable {
    List<Media> getMedias();
    void addTrack(Media media, Codec codec, Receiver source) throws ConsumerException;
    @Override void close();
}
```

- Go's `(value, error)` becomes checked exceptions at module boundaries (`ProducerException`, `ConsumerException`); runtime exceptions internally.
- `Producer.run()` is a blocking I/O loop submitted to a virtual thread by the orchestrator — direct Loom analog of `go conn.Start()`.

### Packet pipeline

```java
public interface Receiver extends AutoCloseable {
    Media media();
    Codec codec();
    void subscribe(Sender child);
    void unsubscribe(Sender child);
    void input(RtpPacket packet);
    long bytesReceived();
    long packetsReceived();
}

public interface Sender extends AutoCloseable {
    void start();                            // spawns drain virtual thread
    boolean offer(RtpPacket packet);         // non-blocking; false = dropped
    State state();
    long drops();
    enum State { NEW, CONNECTED, CLOSED }
}
```

Concrete `BufferedSender` implements `Sender` with a `LinkedBlockingQueue<RtpPacket>` (sized 4096 video / 64 raw / 128 audio — matches go2rtc) drained by one virtual thread.

### Packet ownership: reference-counted via Netty `ByteBuf`

```java
public final class RtpPacket {
    private final ByteBuf payload;           // PooledByteBufAllocator
    private final int seq, payloadType;
    private final long timestamp;

    public RtpPacket retain()  { payload.retain(); return this; }
    public void      release() { payload.release(); }
}
```

Producer creates one packet; calls `retain()` once per subscribed Sender; each Sender calls `release()` after handling. Zero-copy fan-out. Netty leak detector at `PARANOID` in tests, `SIMPLE` in prod.

This is the one place core/ depends on Netty (`ByteBuf` field). The alternative — a custom `Buffer` abstraction — is more code than it's worth.

### Connection

Abstract class (not a record — records can't be subclassed) that Producer/Consumer implementations extend for `/api/streams` introspection: ID, FormatName, Protocol, RemoteAddr, Source, URL, SDP, byte counters, sender/receiver lists.

### Concurrency mapping

| Go | Java 21 |
|---|---|
| `go fn()` | `Thread.ofVirtual().start(fn)` |
| `channel` | `BlockingQueue` (bounded) |
| `sync.Mutex` | `ReentrantLock` or `synchronized` |
| `atomic.Int32` | `AtomicInteger` |
| `context.Context` cancellation | `Thread.interrupt()` checked at blocking calls |

---

## 6. Stream orchestrator (`runtime/`)

### Module registry

```java
public final class ModuleRegistry {
    private final Map<String, SourceFactory> sourceSchemes = new ConcurrentHashMap<>();
    private final Map<String, String>        aliases       = new ConcurrentHashMap<>();

    public void registerSource(String scheme, SourceFactory factory);
    public void registerAlias (String fromScheme, String toScheme);
    public Producer dial(URI source) throws ProducerException;
}
```

Each input module calls `registry.registerSource("scheme", Factory::new)` during init.

### Stream

```java
public final class Stream implements AutoCloseable {
    private final String name;
    private final List<ProducerHandle> producers = new CopyOnWriteArrayList<>();
    private final List<Consumer>       consumers = new CopyOnWriteArrayList<>();
    public void addConsumer(Consumer c) throws StreamException;
    public void removeConsumer(Consumer c);
    public List<ProducerInfo> info();
}
```

`CopyOnWriteArrayList` for both lists — read-heavy (every fan-out reads `consumers`); writes are rare (attach/detach).

### ProducerHandle state machine

```
NONE → MEDIAS → TRACKS → RUNNING ─→ RECONNECTING ─→ RUNNING
                            │              │
                            └─→ CLOSED ←───┘
```

Per-handle `ReentrantLock` guards transitions.

### addConsumer codec negotiation

Port of `internal/streams/add_consumer.go`:

```
for each producer:
    dialIfNeeded()
    for each (consMedia, prodMedia):
        pair = MediaMatcher.match(prodMedia, consMedia)
        if pair != null:
            receiver = handle.getTrack(prodMedia, pair.producerCodec())
            cons.addTrack(consMedia, pair.consumerCodec(), receiver)
            anyMatch = true
    if anyMatch: handle.start()        // idempotent; spawns worker thread
if !anyMatch: throw StreamException("no matching codecs: ...")
consumers.add(cons)
```

Transcoding is **not** automatic in MVP-1. Codec mismatches throw. (MVP-2 adds the transform-hook layer; transcoding routes inserted by `module-transcode`.)

### Worker + reconnect

```java
private void workerLoop() {
    Duration backoff = Duration.ofSeconds(1);
    while (state.get() != CLOSED) {
        try { producer.run(); backoff = Duration.ofSeconds(1); }
        catch (Throwable t) { log.warn("producer {} failed", url, t); }
        if (state.get() == CLOSED) return;
        state.set(RECONNECTING);
        Thread.sleep(backoff);
        backoff = capped(backoff.multipliedBy(2), Duration.ofSeconds(10));
        if (!redial())          continue;
        if (rebindReceivers())  state.set(RUNNING);
        else                    state.set(TRACKS);     // consumers must re-attach
    }
}
```

Backoff: 1s → 2s → 4s → 8s → 10s (capped). Exactly matches go2rtc's behavior.

`rebindReceivers()` tries to remap existing Receivers onto the new producer's tracks; viewers keep streaming through the reconnect if media types still match.

### Transform hook (placeholder for MVP-2)

`Stream` exposes a `List<TrackTransform> transforms` field. Empty in MVP-1; `module-transcode` populates it in MVP-2 between Receiver and `cons.addTrack`. Designed-in now to avoid an API break later.

---

## 7. RTSP Producer (`module-rtsp/`)

### Transport

**TCP interleaved only.** RTP frames are `$`-prefixed inline in the RTSP TCP connection. UDP is phase-2.

### Netty pipeline

```
RtspDecoder              (Netty built-in: io.netty.handler.codec.rtsp)
RtspEncoder              (Netty built-in)
InterleavedFrameDecoder  (custom, ~80 LOC, splits $-prefixed RTP frames)
RtspClientHandler        (state machine: DESCRIBE → SETUP×N → PLAY → keepalive)
RtpDeliveryHandler       (forwards RTP bytes to channel→Receiver map)
```

Hand-written parts:
- **InterleavedFrameDecoder** — peek for `$` (0x24), read `[channel:1][length:2][rtp-bytes:length]`.
- **SDP parser** (`parsers/`) — line-oriented `m=`/`a=rtpmap:`/`a=control:`/`a=fmtp:`. ~150 LOC, no library dependency.
- **Auth** — Basic + Digest. ~100 LOC.

### Producer API

```java
public final class RtspProducer extends Connection implements Producer {
    public RtspProducer(URI uri, NioEventLoopGroup group);
    @Override public List<Media> getMedias() { connectAndDescribe(); ... }
    @Override public Receiver getTrack(Media m, Codec c) throws ProducerException { sendSetup(...); ... }
    @Override public void run() { sendPlay(); keepaliveLoop(); }
    @Override public void close() { channel.close(); }
}
```

`Media.id()` carries the SDP `a=control:` URL (same convention as `pkg/core/media.go`).

### Codec discovery

SDP → `List<Media>` with one `Codec` per `rtpmap` line. Orchestrator handles negotiation.

### Threading

| Concern | Thread |
|---|---|
| Socket reads | Netty event loop (shared `NioEventLoopGroup`, 1× CPU count) |
| `run()` blocking | Orchestrator's virtual thread |
| `Receiver.input(pkt)` | Netty event loop (sync, must stay fast) |
| `Sender` drain | One virtual thread per Sender |

Event loop must not block. Heavy work hands off via `Sender.offer()`.

### Module wiring

```java
public final class RtspModule {
    public static void register(ModuleRegistry registry, NioEventLoopGroup group) {
        registry.registerSource("rtsp",  uri -> new RtspProducer(uri, group));
        registry.registerSource("rtsps", uri -> new RtspProducer(uri, group));   // post-MVP
    }
}
```

### Out of scope for MVP-1

- UDP transport
- RTSPS (TLS)
- ONVIF backchannel
- H.265-specific NAL repack (forwarding only; codec-agnostic)

---

## 8. HLS Consumer (`module-hls/`)

### Pipeline

```
Receiver (H.264 RTP)  ┐
                       ├─→ MpegTsMuxer ─→ SegmentBuffer ─→ HTTP handler
Receiver (audio  RTP) ┘                    (3 × 2s rolling)
```

- **MpegTsMuxer** (`containers/`) — hand-port of `pkg/mpegts`. ~400 LOC. PAT/PMT, PES, continuity counters, H.264 AVCC ↔ Annex-B.
- **SegmentBuffer** — `ConcurrentLinkedDeque<Segment>` capped at 3. Each `Segment` = `ByteBuf` + duration + seq#. Rolling 6 s. `EXT-X-TARGETDURATION=2`.
- **HTTP handler** — registered with `http/`:
  - `GET /api/stream.m3u8?src={name}` → media playlist
  - `GET /api/hls/segment.ts?src={name}&seq={n}` → segment bytes

### Why MPEG-TS, not fMP4

MPEG-TS hand-muxes more easily; gets us to first-frame-in-browser faster. fMP4/CMAF lands in MVP-2 alongside ABR. MPEG-TS endpoints stay for compatibility.

### Playlist (live, no `#EXT-X-ENDLIST`)

```
#EXTM3U
#EXT-X-VERSION:3
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:147
#EXTINF:2.000,
segment.ts?src=cam5&seq=147
...
```

### Segment boundaries

Break only at IDR keyframes. Audio aligns. Safety net: force break after 4 s without IDR.

### Threading

Muxer runs **synchronously** on the Netty event loop — no extra threads in the consumer hot path. HTTP handler reads the deque under a `StampedLock` (read-optimized).

### Audio in MVP-1

G.711 (PCMU/PCMA) passes through to MPEG-TS. Works in desktop browsers and `ffmpeg`; fragile on iOS Safari. Acceptable for MVP-1; AAC transcoding ships in MVP-2.

### Out of scope for MVP-1

- AAC audio
- Master playlist / ABR
- fMP4 / CMAF
- Persistent segment IDs across pod restarts
- Cache headers

---

## 9. Cluster module (`cluster/`)

### Sharding model

- **Configurable shard count** (default 256, override per deployment).
- Camera → shard: `shardId = murmur3(cameraId) % totalShards`.
- Each pod claims a *set* of shards (target = `totalShards / podCount`); shards claimed in shard-id order.
- Cameras follow their shard. Pod A owning shard 42 ⇒ pod A dials any camera hashing to 42.

### Lease primitive

`coordination.k8s.io/v1.Lease`, one per shard, in a dedicated namespace.

```yaml
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: { name: go2rtc-shard-042, namespace: go2rtc }
spec:
  holderIdentity:        go2rtc-pod-3
  leaseDurationSeconds:  3
  renewTime:             "2026-05-15T12:34:56.789Z"
```

**Aggressive 3 s / 1 s renew** for ~3–5 s failover (operator's call; default is overridable).

Client: fabric8 Kubernetes Client.

### ShardManager

```java
public final class ShardManager implements AutoCloseable {
    public void start();              // schedules 1-second tick
    public void addListener(ShardChangeListener l);
}

private void tick() {
    var target   = totalShards / currentPodCount();
    var assigned = leases.listClaimedBy(podId);

    for (var id : assigned) leases.renew(id);
    if (assigned.size() < target) tryClaimMore(target - assigned.size());
    if (assigned.size() > target) releaseExtras(assigned.size() - target);
    diffAndNotify(assigned);
}
```

`currentPodCount()` comes from a fabric8 informer on the StatefulSet's `EndpointSlice`.

### Camera activation

```java
shardManager.addListener(new ShardChangeListener() {
    @Override public void onClaim(ShardId id)   { config.camerasInShard(id).forEach(streams::activate); }
    @Override public void onRelease(ShardId id) { config.camerasInShard(id).forEach(streams::deactivate); }
});
```

`streams.activate(cam)` creates the `Stream`, creates the `HlsConsumer`, dials the RTSP producer — same code path as a single-process deployment.

### Failover timeline (with 3 s/1 s leases)

```
t=0   pod-3 holds shard 42 (renewTime=0)
t=1   pod-3 renews          (renewTime=1)
t=2   pod-3 dies
t=3   pod-0 tick: lease age 2 s, still valid
t=4   pod-0 tick: lease age 3 s = expired → CAS claim → succeeds
       → onClaim(42) fires → camera dials begin
t=5   viewer's HLS poll fails (was hitting pod-3)
       → ingress consistent-hash retry without pod-3 → pod-0
       → pod-0 has the camera ready
       → playback resumes
```

End-to-end recovery: ~5 s. Within typical HLS player tolerance.

### Pod lifecycle

**Startup:** `ShardManager.start()` → first tick claims shards → `onClaim` activates cameras → `/healthz` returns 200 → K8s marks Ready.

**Shutdown:** SIGTERM → `/healthz` → 503 → K8s drops pod from Service → `releaseAll()` deletes owned Lease records → wait 5 s for in-flight segments → close all Streams → exit. `preStop` hook + `terminationGracePeriodSeconds: 30`.

### Single-process mode

When `cluster.enabled: false`, `ShardManager` is replaced with a stub that claims all shards immediately. Dev/test convenience; same code paths.

### Capacity

- K8s API load: `totalShards / podCount × 1 renewal/sec`. At 256 shards / 10 pods = ~25 PATCHes/sec per pod. K8s API handles this trivially.
- Watch overhead: 1 informer on `Lease`, 1 on `EndpointSlice`. ~2 long-poll connections per pod.

---

## 10. HTTP / Routing (`http/`)

Helidon Níma 4.x. Virtual-thread-per-request. Native `HttpRouter` with a fluent API:

```java
router.get ("/api/stream.m3u8",     PlaylistHandler::handle);
router.get ("/api/hls/segment.ts",  SegmentHandler::handle);
router.get ("/api/streams",         StreamsApi::list);
router.get ("/healthz",             health::ready);
router.get ("/api/log",             LogApi::recent);
```

### Module registration

Each output module exposes a `register(HttpRouter, Streams)` static method. `app/` calls them in order:

```java
HttpServer http = new HttpServer(cfg.http());
RtspModule.register(registry, eventLoopGroup);
HlsModule .register(http.router(), streams);
ClusterModule.start(cfg.cluster(), streams, k8sClient);
http.start();
```

### Ingress

NGINX consistent-hash on `$arg_src`:

```nginx
upstream go2rtc {
    hash $arg_src consistent;
    server go2rtc-0.go2rtc-headless;
    server go2rtc-1.go2rtc-headless;
    ...
}
```

A request for `?src=cam5` lands on the same pod across pod-count changes. Combined with K8s Leases, this is the routing strategy: ingress puts the request on the right pod 95+% of the time; lease ownership is the authority for which pod actually dials the camera.

When ingress mis-routes a request (rare; happens during a *scaling event* while ingress and lease state are briefly out of sync — note this is distinct from the failover path in §9, where the failed pod is already removed from ingress and consistent-hash naturally selects a survivor), the receiving pod consults the shard map and **proxies the request internally** to the lease holder. Simple pass-through; no segment re-mux.

---

## 11. Configuration (`config/`)

YAML, loaded once at startup. Not hot-reloadable in MVP-1 (rolling restart via ConfigMap rollout).

### Schema

```yaml
http:
  listen: "0.0.0.0:1984"
  basePath: "/"
  staticDir: null

cluster:
  enabled: true
  totalShards: 256
  leaseNamespace: "go2rtc"
  leaseDurationSeconds: 3
  renewIntervalSeconds: 1
  podId: "${POD_NAME}"

log:
  level: "info"
  format: "json"
  perModule:
    rtsp: "debug"
    cluster: "info"

rtsp:
  connectTimeoutSeconds: 5
  keepaliveIntervalSeconds: 30

hls:
  targetDurationSeconds: 2
  segmentsInPlaylist: 3

streams:
  cam-front-door:
    low:  "rtsp://192.168.1.10:554/sub"
    high: "rtsp://192.168.1.10:554/main"     # populated but unused in MVP-1
  cam-garage:
    low:  "rtsp://${GARAGE_USER}:${GARAGE_PASS}@192.168.1.11:554/sub"
    high: "rtsp://${GARAGE_USER}:${GARAGE_PASS}@192.168.1.11:554/main"
```

### Env-var substitution

`${VAR}` and `${VAR:-default}`, applied during YAML parse. Mandatory for K8s — secrets come from mounted env vars, never inline.

### Redaction

Jackson serializer in `config/` masks credentials in any JSON output (`/api/streams`, log lines) as `***`. Automatic via type binding.

### Layering

1. Embedded `default.yaml` in the JAR (defaults)
2. Mounted ConfigMap at `/etc/go2rtc/config.yaml`
3. Env overrides: `GO2RTC_CLUSTER__TOTAL_SHARDS=512` (double-underscore → nested key)

### Validation

At startup, fail-fast on:
- Empty `streams`
- Non-`rtsp://` URIs in MVP-1
- `renewIntervalSeconds × 3 > leaseDurationSeconds`
- Missing required env vars referenced via `${VAR}` (no default)

JSON Schema generated from records, committed for editor tooling.

`config-validate` CLI subcommand for K8s `initContainer`:

```sh
java -jar go2rtc.jar config-validate /etc/go2rtc/config.yaml
```

---

## 12. Testing (`*/src/test`, plus `infra/k8s-test/`)

Five tiers, four CI lanes.

### Tier 1 — Unit (every PR, <2 min)

- Parsers (RTP, H.264 NAL, AAC ADTS) golden-byte tests
- Codec wildcard matching
- Shard hashing distribution (±5% variance across 1000 cameras)
- Config parse matrices, env substitution, redaction
- **ArchUnit** module-boundary enforcement

### Tier 2 — Component (every PR, ~3 min)

- `RtspDecoder` + `InterleavedFrameDecoder` via Netty `EmbeddedChannel`
- `HlsConsumer` end-to-end with simulated `RtpPacket`s; output validated by spawning `ffprobe`
- `ShardManager` with fake `LeaseClient`, manual scheduler, scripted pod-add/remove
- `MpegTsMuxer` golden segments

### Tier 3 — Integration (every PR, ~5 min, Testcontainers)

- `RtspProducerIT` against `mediamtx` Testcontainer serving an MP4 loop
- `HlsModuleIT` end-to-end `mediamtx → Java app → ffmpeg consumer`
- `ConfigLoaderIT` full app boot with mounted YAML + env

### Tier 4 — Cluster (nightly + main, ~15 min, `kind`)

- 2-pod deploy, 8 cameras, all dialed exactly once
- Lease rebalance on scale-up
- Forced pod kill → survivor claims within ~5 s
- Ingress consistent-hash test
- Player retry after pod kill

Manifests in `infra/k8s-test/`: StatefulSet, Headless Service, NGINX Ingress, ConfigMap. Same shape as production.

### Tier 5 — Soak (weekly + pre-release, ~1 h)

- 100 concurrent streams/pod for 1 h: heap growth <10% steady-state
- Netty `ByteBuf` leak detector PARANOID
- GC p99 pause <50 ms (JFR)
- Reconnect storm

### PR gates

- Required: Tier 1, 2, 3.
- Required for release: Tier 4 passing.
- Tier 5 is a weekly + manual-dispatch release gate.

### Coverage

JaCoCo 80% gate on `core/`, `runtime/`, `parsers/` only. No gate elsewhere (output modules dominated by I/O paths better verified via integration tests).

### Test data

- `parsers/src/test/resources/` — recorded RTP/RTSP byte sequences from real cameras
- `containers/src/test/resources/` — golden MPEG-TS segments (regenerated by `make goldens`)
- `infra/k8s-test/fixtures/` — `mediamtx` config + 30 s MP4 loop

---

## 13. Deployment (`infra/`)

### StatefulSet (not Deployment — leases want stable identities)

- `replicas: 2` minimum for HA; HPA tunes upward by CPU
- `terminationGracePeriodSeconds: 30`
- `preStop` runs `releaseAll`
- Resources per pod: requests `2 vCPU / 2 GiB`, limits `4 vCPU / 4 GiB` (sized for ~50 cameras/pod in MVP-1; doubled for MVP-2 with two variants per camera)
- ServiceAccount with `coordination.k8s.io/leases` create/get/list/watch/update/delete + `discovery.k8s.io/endpointslices` get/list/watch

### Headless Service + ClusterIP Service

- Headless (`clusterIP: None`) for stable pod DNS (`go2rtc-0.go2rtc-headless`) — used by NGINX upstream
- ClusterIP for `/healthz` and other intra-cluster traffic

### NGINX Ingress

```nginx
upstream go2rtc { hash $arg_src consistent;
                  server go2rtc-0.go2rtc-headless;
                  server go2rtc-1.go2rtc-headless; }
server { location /api/ { proxy_pass http://go2rtc; } }
```

### Observability hooks (MVP-1 minimal; expand in later phases)

- `/healthz`, `/readyz` for K8s probes
- `/metrics` Prometheus endpoint with: stream count, active producers, active consumers, segment buffer fill, ByteBuf alloc counters, lease claim/release events
- Structured JSON logs (Logback)
- Per-stream tracing deferred to a later phase

---

## 14. MVP-1 acceptance criteria

Done when **all** of these pass:

1. A YAML config with 8 cameras (real `mediamtx` instances or 8 RTSP fixtures) starts cleanly on a `kind` cluster with 2 pods.
2. Each pod owns exactly 4 cameras (consistent hash). Zero duplicate camera connections.
3. `curl http://ingress/api/stream.m3u8?src=cam5` returns a valid media playlist within 1 s of pod boot.
4. `ffmpeg -i http://ingress/api/stream.m3u8?src=cam5 -t 30 out.mp4` produces a 30 s valid H.264 file.
5. `kubectl delete pod go2rtc-0 --grace=0` → survivor claims its shards within ~5 s; `ffmpeg` reconnects and continues playback within HLS retry tolerance.
6. Tier 1, 2, 3 CI green on every PR. Tier 4 green on main.
7. JaCoCo 80% on `core/runtime/parsers/`.
8. Configurable via ConfigMap; pod restart picks up new config; no hot reload required.
9. `/healthz` and `/metrics` endpoints functional.
10. Single-process mode (`cluster.enabled: false`) works for `docker run` and local dev.

---

## 15. MVP-2 sketch (not specced in this doc)

1. **Audio transcoding** — JavaCV `libavcodec` (PCMU/PCMA → AAC). New `module-transcode` inserts via the `TrackTransform` hook in `runtime/`. ~14 GB total memory headroom assumed across 1000 streams × 2 variants × ~7 MB.
2. **ABR master playlist** — `module-hls` extension. Per-camera config gains `variants:` block. `low.m3u8` + `high.m3u8` + master `stream.m3u8`.
3. **fMP4 / CMAF** — co-exists with MPEG-TS. New endpoint `GET /api/stream-fmp4.m3u8`.
4. **A/V drift correction** — RTP timestamp → MPEG-TS PTS/DTS mapping with shared clock origin.
5. **Browser E2E in CI** — Playwright Chrome, video element `HAVE_ENOUGH_DATA` ≤ 3 s, playback monotonic for 10 s.
6. **GC + Netty allocator tuning** under measured load.

### Doors that MVP-1 must leave open

- `runtime/` exposes `List<TrackTransform>` hook (empty in MVP-1, populated in MVP-2)
- `module-hls` `PlaylistHandler` is strategy-pluggable (media playlist only in MVP-1; master playlist strategy in MVP-2)
- `Stream` orchestrator handles N Receivers per producer per kind (single in MVP-1; multi in MVP-2)
- Config schema's `variants` shape is forward-compatible

Subsequent phases (WebRTC, RTMP, ONVIF, vendor modules, hardware capture, recording) get their own brainstorm + spec each.

---

## 16. Estimated effort

Order-of-magnitude, single engineer:

| Phase | Estimate |
|---|---|
| MVP-1 (this spec) | **~6–8 weeks** |
| MVP-2 (transcode + ABR + fMP4) | ~6–8 weeks |
| First production deploy at scale (1000+ cams, tuning, ops runbook) | ~4 weeks after MVP-2 |
| Each additional source/sink module (RTMP, WebRTC, ONVIF, etc.) | 2–6 weeks |
| All vendor camera modules | 1–2 weeks each |

Multi-engineer parallelizes well: `module-rtsp`, `module-hls`, `cluster`, `http`+`config` are largely independent after Sections 4–5 of this design are coded.

---

## 17. Open risks (to revisit before implementation)

1. **JavaCV native libs and K8s base images** — Bytedeco ships multi-arch artifacts but container size grows ~150 MB. Confirm builder image strategy before MVP-2 starts.
2. **Helidon Níma maturity** — relatively new. Worst case we fall back to `com.sun.net.httpserver.HttpServer` (JDK built-in, virtual-thread compatible) or Jetty 12 with the Loom executor. Validate during MVP-1 week 1.
3. **Aggressive 3 s leases at high pod counts** — K8s API churn at 64-pod scale could approach control-plane limits. Pre-flight on a production-shaped `kind` cluster early.
4. **`mediamtx` as the sole IT fixture** — covers RTSP but not vendor-specific quirks. Add captured-PCAP replay tests once we encounter the first real camera that exposes a quirk.
5. **Reference-counted `ByteBuf` discipline** — Java teams often misuse refcounting. Mandate code review focus + Netty leak detector PARANOID in tests + ArchUnit rule that `RtpPacket` instances must only flow through type-checked APIs.
