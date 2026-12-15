# Changelog

All notable changes to this project are documented here. Format loosely
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the project
uses semantic versioning.

**Retracted versions: v0.8.3, v0.8.4, v0.8.5.** They carry a session "goodbye"
that tore down live links; v0.8.4 also shipped with a failing test suite. They
are marked `retract` in go.mod, so `go get` will not select them. Use v0.8.6 or
later. Nothing is deleted: the tags stay published because builds that already
resolved them must keep resolving them.


## [Unreleased]

### Added
- **Onion routes for directed packets.** A node can send directed payloads
  to a peer through 2 or 3 relays of the caller's choice
  (`OpenOnionRoute` / `SendOnion`, FFI `Moss_OpenOnionRoute` /
  `Moss_SendOnion`) without contacting the peer and without any relay
  learning both ends. Packets are fixed-size Sphinx packets built with
  lightning-onion; the target proves the sender by a signature only it can
  read. A node relays others' onion traffic only when its owner opted in
  (`onion_relay.enabled`, default off, or `Moss_SetOnionRelay`), and within
  `onion_relay.max_bandwidth_kbps`. A relay that refuses, is over its limit
  or cannot reach the next hop answers back along the route, so the sender
  learns which hop failed (codes -16 to -19, event 13). Onion keys and
  relay consent travel in a new signed `onion_advert` gossip envelope that
  carries no address; peer announcements are unchanged. See docs/API.md, Onion Routes, and docs/KNOWN_LIMITATIONS.md.
- **Onion rendezvous.** Two ends reach each other over onion routes without
  either learning the other's node id or address: each registers a mailbox
  with a fresh id and onion key at a relay it keeps a session with, and the
  other routes to that mailbox through its own relay
  (`OpenOnionRendezvous` / `OpenOnionRendezvousRoute`, FFI
  `Moss_OpenOnionRendezvous` / `Moss_OpenOnionRendezvousRoute` /
  `Moss_CloseOnionRendezvous`). Relays declare an operator
  (`onion_relay.operator`, at most 64 bytes, in the signed advert; Go's
  `SetOnionRelay` returns an error for a longer one), routes can require
  distinct operators, and `Moss_OnionRouteRelays` reports a route's relays
  with their operators.
- **Onion options are checked.** A route refuses an option its kind cannot
  use, and the FFI refuses a `distinct_operators` other than 0 or 1 or a
  malformed issuer or token, with `ErrOnionOptionInvalid`
  (`MOSS_ERR_CONFIG_INVALID`) and the reason in `Moss_LastError`. Go hosts
  pin the fast relay authority with `Config.OnionFastAuthority`.
- **A node keeps sessions with two anchor relays.** A node that pins a fast
  relay authority treats a consenting relay that authority certifies as an
  anchor, recognised by its certificate in the advert the relay sends on
  connect, never by address. Until it holds sessions with two, discovery
  dials the anchors it knows an address for beyond the neighbor goal, so a
  rendezvous can open at a relay the node already reaches even when its
  first neighbors forward no adverts. Knowing none, it probes: one peer per
  dial pass that it never contacted, at most eight at once, each closed
  once it shows it is no anchor while the node is past its goal. A full
  onion directory keeps the adverts of peers the node holds a session
  with. MeshInfo reports `anchor_peer_count`.
- **Neighbors and onion routes spread over subnets.** Automatic dials
  (discovery, tracker seeds and kicks, relay upgrades) hold at most
  `max_peers_per_subnet` (default 2) sessions and dials in one /24 (IPv4)
  or /48 (IPv6), and a node that serves no one refuses inbound and hole
  punched sessions past that limit, so one rented address block cannot
  take most of a client's neighbors. Nodes that relay or can relay (onion
  relay consent, an active supernode, a publicly reachable node) accept
  any number. Private, loopback and carrier-grade NAT addresses, anchors,
  `ConnectToPeer` targets, the relays a node reaches for its own onion
  routes and rendezvous, and dials to static peers or by `Connect` are not
  limited, and no session is closed. No two relays of an onion route
  or rendezvous share a subnet, judged by the addresses the node knows
  them at (a relay known only by its advert is unconstrained); when no
  such set exists the route fails with `ErrOnionNoRoute`, saying it needs
  relays from distinct subnets.
- **A host can retire a silent rendezvous relay.** An end keeps waiting at
  its guard relay, so a call that went silent used to be rebuilt at the
  same relay. `RetireOnionRendezvous` (FFI `Moss_RetireOnionRendezvous`)
  closes a rendezvous the node opened and retires its relay: it stops being
  the guard and goes last among the relays the node's rendezvous wait at
  for ten minutes. An address the node does not hold is refused with
  `ErrOnionNoRoute` (`MOSS_ERR_ONION_NO_ROUTE`) and retires nothing;
  nothing a peer sends retires a relay. Retiring never stops a rendezvous
  from opening: with every relay retired it waits at the one whose
  retirement ends soonest.

### Changed
- **Mailbox envelopes name their mailbox in its own field.** Mailbox
  registrations and the packets a relay passes down to a mailbox carry its id
  in `mailbox` instead of `advertised_peer_id`. Relays and clients of the
  two layouts do not reach each other's mailboxes, so they move together.
- **Fast relays.** A consenting relay can pin a Privacy Pass issuer
  (`onion_relay.fast`, RFC 9578 token type 2) and name that issuer's key id
  in its signed advert.
  `Moss_OpenOnionRendezvousRouteWithTokens` pays each relay of a rendezvous
  route one token in the route's probe; the relay spends it once, refuses a
  replay (`refused the token`) and carries the route on a pass budget of its own
  (`pass_kbps`) inside the owner's `max_bandwidth_kbps`, which caps all onion
  forwarding; a relay with no room for a pass refuses before spending the
  token. It is used only by relays that
  advertise the tokens' issuer. `Moss_OpenOnionFastRendezvous` waits at
  such a relay, drawn at random; without tokens fast adverts are ignored.
  A relay counts as fast only with a certificate from the fast relay
  authority the client pins (`onion_relay.fast.certificate`,
  `onion_fast_authority`), so no relay can make itself one.
  The onion advert label is now v4.
- **Onion adverts travel as one nested object.** The five
  `advertised_onion_*` envelope fields are now `onion_advert` with `key`,
  `relay`, `fast_issuer`, `fast_cert` and `operator`, and the signed advert
  label is v5. Nodes of the earlier layout ignore v5 adverts and the other
  way round, so relays and clients move together. Operator tags stay
  self-declared: one party running several untagged relays still counts as
  several operators.

### Fixed
- **A relay tells every session where to relay.** A relay withheld its
  onion advert, and every other one, from a device scored below the
  peer-exchange floor, as every device but the first behind one household IP
  is, so such a device found no relay to wait at and its calls never
  connected. A relay's own advert and the relay adverts it knows now go to
  every session but a graylisted one.
- **A fresh node hears of relays at its first session.** The snapshot of
  onion adverts a node hands a new peer held the 24 freshest of any kind
  for a peer it shares its catalog with, which a peer is from its first
  session on. On a busy network those were all clients, so a node just
  started knew no relay to wait at and no key for the other end's relay,
  and its calls carried nothing for minutes, until enough sessions had
  brought the relays in by chance. The snapshot of 24 now takes relay
  adverts first and fills what room they leave with the others.
- **What a new session is told fills its room with what the peer can use.**
  The 24 freshest peers of the catalog were taken before those without an
  address, known only through a relay, and the joiner itself were left
  out, so a node with many relayed peers named few contacts a newcomer
  could dial, or none. The joiner's own advert likewise took one of the 24
  places among the onion adverts. Both are now left out before the 24 are
  counted.
- **A fast relay on Windows opens its spent tokens after a torn append.**
  The file was opened for appending, and Windows then refuses to truncate
  it, so a relay whose last append a crash cut short did not start, and a
  failed append could not be cut back. The file is opened for plain
  writing and each nonce is written after the last whole one.

## [0.8.32] - 2026-09-16

### Changed
- **Masq (the peer-to-peer uTLS Chrome masquerade) is now on by default —
  opt-out, not opt-in.** `mesh.DefaultConfig()` returns
  `MasqConfig{Enabled: true, CoverSNI: "en.wikipedia.org"}`, so every direct
  TCP leg (dial and listener) rides inside a Chrome-shaped TLS stream unless
  a deployment explicitly asks for the bare Noise path with
  `{"masq":{"enabled":false}}`. The public `moss.Config`/FFI path inherits
  this: a nil `Masq` pointer or a JSON config that omits the `masq` block
  means "the default" (masked), never "off" — only an explicit block
  overrides. `DefaultOfflineConfig` (the air-gapped preset) pins masq OFF:
  an isolated site has no DPI to hide from, and the TLS layer would only
  tax loopback/LAN traffic that never leaves the host. The shared cover SNI
  (`en.wikipedia.org`) means two stock nodes interoperate without
  coordinating; a node that opts out can only talk to peers that also
  opted out, since the masquerade replaces the plain TCP ear.


## [0.8.31] - 2026-09-16

### Fixed
- **The UDP handshake hot path no longer scans the pending table on every
  init.** `handleHandshakeInit` called `prunePendingServerHandshakes` — an
  O(pending) walk (up to 1024) under its own lock — on every handshake
  initiation, and even on a retry from an already-tracked peer whose slot was
  about to be overwritten regardless. All of that ran on the single read-loop
  goroutine that already serializes AEAD and Noise for every session, so a
  100-peer join wave paid 100 full scans in the hottest path in the node. The
  reap is now conditional: it fires only when a genuinely new peer finds the
  table full, inside the lock section that checks capacity, and it reaps only
  entries past the TTL (previously the unconditional per-init scan pointlessly
  expired other peers' live handshakes during a retry).

## [0.8.30] - 2026-09-16

### Fixed
- **One slow peer can no longer make another peer's DMs vanish.** The single
  `dispatchLoop` invoked the application's packet/relay callback inline, and
  that callback is a synchronous FFI call (decrypt, write to disk). One
  application parked on sender A froze the only consumer, so every other
  sender's payloads piled up behind it in the shared 1024-deep `dispatchCh`
  until it filled — at which point the producers' non-blocking sends began
  dropping messages from peers that had nothing to do with A. Directed delivery
  now shunts each payload to a per-sender bounded queue drained by its own
  worker (the directed twin of the per-channel `localQueues` split already used
  for pub/sub): a slow sender drops only its own traffic once its queue fills,
  and per-sender order is preserved. The map is bounded by `MaxPeers` so a
  relay source spraying distinct keys cannot grow it without limit.

## [0.8.29] - 2026-09-16

### Fixed
- **Envelope eviction is O(1), not a scan of the whole cache.** `Cache.removeLocked`
  walked `envOrder` (up to `maxCachedEnvelopes=4096` ids) and re-sliced it on
  every removal, and `purgeLocked` called it once per expired slot — so a burst
  past the cap paid thousands of linear scans. `envOrder` is now a
  `container/list` with a parallel `envIndex` (id → node), making both the FIFO
  pop and an arbitrary removal O(1). Cap, ring and second-bucketed TTL-purge
  semantics are unchanged.
- **A session at the inbound-stream cap now reports its losses.** Once a
  session held `maxInboundStreams` (1024) streams, `readLoop` discarded every
  further packet by silently skipping a `nil` stream — a loss class invisible
  to `stream_drops`, which only counts buffer-full drops on an existing stream.
  A stream-id flood therefore emptied a session's stream table while looking
  perfectly healthy in the dashboard. `streamCapDrops` is charged per
  rejection and surfaced as `stream_cap_drops` in both the debug-plane `drops`
  and the Axiom `node_stats`; the triage line for `outbound_drops` is corrected
  from the stale 32-deep to the current 64-deep queue.

## [0.8.28] - 2026-09-16

### Fixed
- **Peer registration no longer serializes a join storm.** `registerPeerFrom` ran its heavy tail — IP-colocation recalculation, the known-peer snapshot, self-introduction, the announce broadcast, relay-session migration and `maintainTopicMesh` per channel — synchronously in the accept loop, all under or adjacent to the node's write lock. A 100-peer wave therefore queued ~100 write acquisitions and ~500 read acquisitions in series, stretching a sub-second join into minutes. The tail now runs in one `wg`-tracked goroutine bounded by `rootCtx`, in the same envelope order; the capacity check releases the lock for its victim scan and re-verifies on re-acquire, so a slot freed in the window is taken without evicting anything.
- **Overflow victim selection stopped scoring under the write lock.** `selectOverflowPrunePeerLocked` called `peerScore` for every peer and twice per comparison while `n.mu` was held for writing — the one path that violated the repo's own "peerScore must never run under `n.mu`" rule, and the longest write hold on the inbound path at capacity. It now snapshots candidates under a read lock, scores them outside the lock, and ranks by cached score (one scoring call per candidate instead of `P + 3C`).
- **One `IWANT` costs one lock, not sixty-five.** The serve loop consulted `isSuppressed` per message id, each consult a full write-lock round trip — 65–66 acquisitions per request, ping-ponging against graft, prune and registration on every peer's recovery path. Suppression is now resolved for the whole batch inside the dedup section that already held the lock (3.8x faster measured on a 64-id request); rollback semantics on a refused enqueue are unchanged.
- **Mesh selection is a batch, not a per-candidate lock storm.** `selectMeshCandidates` and `selectHighScoringCandidates` took a read lock per candidate for the outbound check, another per candidate for eligibility, and scored each two to five times — up to 2400 scoring calls and 1600 lock acquisitions per second on a 250 ms heartbeat with 200 known peers. Both paths now share one snapshot: a single read lock, a single pub/sub read, and one scoring pass per connected candidate run outside `n.mu` (184 ns vs 520 ns per candidate measured). Peers with no live connection are no longer scored at all — an unconnected candidate is ineligible regardless, and scoring one fires a non-memoized FFI callback.

## [0.8.27] - 2026-09-16

### Fixed
- **Scoring no longer decodes and re-invokes the application callback per envelope.** `peerScore` hex-decoded the 64-char hex id and fired a synchronous `scoringCB` (behind FFI, `C.CBytes` per call) on every gate — `O(N log N)` times per sort. `gossip.Engine.AdjustedScore` now memoizes the adjusted score per `(peer, base)` and the callback runs at most once per base change (≤1/s under `Tick`); `DecodePeerKey` is the single decode site. Unknown peers are never memoized.
- **Join-time self-announce no longer spams `N×(N-1)` envelopes.** Each accept broadcast its own identity to all peers; a 100-peer join wave sent ~9900 identical self-announces before they died at the `meaningfulChange` gate, burning recipients' `announceBudget`. `registerPeerFrom` now funnels through `announceSelfToPeers`, which reuses the forward gate's own `announceForwards[localID]` (10s `announceForwardCooldown`) — at most one self-broadcast per window for the whole wave. Joiners still learn the peer via `sendKnownPeerSnapshot`; supernode/meaningful address changes stay ungated.
- **Relay promotion and binding refresh no longer spray overlapping generations.** `promoteRelayPeers` stamped `directProbes` at attempt start with a 1s cooldown while arming a 5s punch budget every 3 ticks — guaranteed overlap of 2–3 live `tryDirectUpgrade` generations per target, each spawning its own `Coordinator.Plan` dials. The stamp is now the attempt's budget end (+`Heartbeat` breather), so at most one live attempt per target; dials are deadline-clamped to the remaining budget. `refreshExternalAddress` (spawned per accept) walked all peers serially and never short-circuited — now bounded to 3 peers with early exit on first confirmed mapping.

## [0.8.26] - 2026-09-16

### Fixed
- **Ping probes no longer serial-kill healthy peers.** `sendPingTargets` wrote
  pings serially and stamped `pingSentAt` at collect time. One stalled
  `WritePacket` (5s writeMu) delayed every peer behind it in the same pass,
  so `collectPruneLocked` charged them each a phantom miss; six passes killed
  a healthy session (`peerDisconnectMissLimit`). Pings on a running node are
  now dispersed over a bounded pool (`pingSendWorkers=16`, `wg`-tracked under
  `rootCtx`); a failed send clears `pingPending/pingSentAt` via
  `clearFailedPings` so it retries next pass instead of aging into a miss,
  and a `Stop` mid-pass drains and disarms. The 6-miss semantics are
  untouched — a miss is now only a genuinely-expired round trip.
- **IP-colocation penalties no longer take N write locks per join/leave.**
  `recalculateIPColocationPenalties` called `ApplyIPColocationPenalty` once
  per peer, each taking `gossip.Engine.mu` for a single write. Now it counts
  hosts once and applies the whole batch under one
  `ApplyIPColocationPenalties` acquisition. Ranking unchanged.
- **IWANT serve no longer overflows the peer queue by 2x.** A full serve of
  `maxIWantServesPerReq=64` into `outboundQueueDepth=32` dropped its tail
  deterministically — half the reply vanished per request, each drop with its
  own rollback lock. The queue is now `64` (matches the serve cap; ~31KB/peer
  resident) and a failed enqueue bails and defers the remaining ids as a
  batch, rolling `IHaveAsk`/`IWantServes` back once. The heal is the next
  `IWANT` for the same ids.

## [0.8.25] - 2026-09-15

### Fixed
- **The relay hot path no longer takes the global write lock per frame.**
  `relayBucketFor` grabbed `n.mu.Lock()` on every forwarded packet even when
  the bucket already existed, so a supernode serialized all its relay traffic
  — and everything else holding that lock — behind a map read. The established
  path is now an `RLock`; the write lock appears only on a source's first
  packet, guarded by a double-check. A default-config node also no longer
  touches `n.mu` at all in the consumer-cap leg (the zero-cap check runs
  before the lock).
- **Refusal handling stopped double-locking the flood path.** A bucket-refused
  packet took the global lock twice in a row (the overload stamp, then the
  supernode-verdict refresh) — precisely on the path the bucket exists to
  throttle. The verdict refresh now runs only on the
  not-overloaded→overloaded transition; recovery stays on the maintenance tick.
- **Relay selection precomputes session load.** `selectRelayPeers` rescanned
  every relay session inside each sort comparison — O(candidates·log·sessions)
  under a read lock that also blocks `relayBucketFor`. One pass over the
  sessions now feeds the comparator a map lookup. Ranking is unchanged.
- **Relayed delivery no longer blocks the transport read loop.** The local
  `dispatchCh` send in `handleRelayData` was blocking: one slow application
  callback parked a per-peer dispatch worker on a shared 1024-deep channel, so
  a stalled consumer became cross-peer head-of-line loss. It is a
  non-blocking send with a `__relay_dispatch_dropped__` count, the same
  contract the relay API packet path already used.
- **Expired relay routes announce themselves instead of blackholing.** Route
  garbage collection reaped idle sessions silently; the origin kept sending
  into a void it could not observe. A reaped route now counts
  `__relay_route_expired__` and the next data frame for it is answered with a
  one-shot `RelayClose`, so the origin tears its session down and
  re-establishes. Tombstones are bounded and cleared by an explicit close.

## [0.8.24] - 2026-09-15

### Fixed
- **Relay economics made visible and configurable.** The relay bandwidth
  bucket previously refused silently: a consumer that overran it saw traffic
  vanish with no counter, no event, and no way to tell a throttled peer from
  a dead one. Refusals now charge `__relay_rate_limited__` and the
  overload-cooldown marker stays wired to the bucket, so `drops` on the debug
  plane shows exactly which consumer starved.
- **`RelaySustainedKiBPS` lifts the per-consumer refill without touching the
  burst.** The old derivation was hardwired to `burst/4` (64 KiB/s at the
  256 KiB default), so a volunteer raising the ceiling alone could not raise
  the floor. Set the new field to the wanted KiB/s; it is clamped to ≤ burst
  and the legacy value remains the default.
- **`RelayConsumerCapBytes` adds a per-minute quota per consumer.** Distinct
  from the instantaneous bucket: a rolling two-window byte total, so a single
  eager consumer cannot run a volunteer's monthly bill off. On trip the relay
  counts `__relay_consumer_capped__`, reaps the route, and sends an explicit
  `RelayClose` to both endpoints — never a silent drop that leaves the origin
  convinced the path is still live. Zero (the default) disables the guard.

## [0.8.23] - 2026-09-15

### Fixed
- **Removed the dead sequential reachability probe.** `confirmReachability`
  probed candidate peers one by one and had no callers left — every path
  goes through `confirmReachabilityParallel`. Deleting it removes a trap
  for future callers: sequential probes time out one after another on a
  symmetric NAT while a working path waits next in line.
- **Tracker re-announce no longer fires in fleet lockstep.** The bootstrap
  loop ran on a fixed `AnnounceInterval` ticker, so 100 peers re-announced
  to the same trackers on the same beat. Rounds now wait on `AnnounceWait`:
  ±10% jitter de-syncs the fleet, and an empty-round doubling backs a quiet
  network off instead of hammering dead trackers, capped at 30 minutes.
  `announceAndConnect` reports its peer yield so the loop knows an empty
  round when it sees one. A zero `AnnounceIntervalSec` (a `Config{}`
  literal that skipped defaults) previously panicked in `time.NewTicker`
  inside the loop's goroutine — a dead process; it now falls back to a 1s
  floor.

## [0.8.22] - 2026-09-15

### Fixed
- **The bridge's MQTT leg dialed the broker on the routing table's word.**
  The mesh leg honors `bind_interface`; the broker leg opened its TCP
  connection with a raw `net.DialTimeout`. A bridge advertises itself as a
  gateway for the mesh it sits on, so under a VPN that the mesh bypasses the
  broker leg left through the tunnel while the mesh spoke from the physical
  WAN — the advertisement named one network and the traffic left through
  another, the same two-addresses-one-node split that `bind_interface`
  exists to close. The dial now goes through `transport.DialerWithBind`
  with the node's `bindIfIndex`, and `moss-bridge` grows a
  `--bind-interface` flag resolved once at startup: it feeds the same
  `cfg.BindInterface` the mesh honors and the broker dial, so both legs
  leave through one NIC and an unusable interface spec is a startup error,
  not a silent split. The raw dial was exactly what
  `TestNoUnboundSocketCallSites` walks `internal/` to catch; the bound
  dialer satisfies it with no new exemption.
- **A stale maintenance tick could revert a fresh supernode transition.**
  `refreshSupernodeStatus` computed its verdict from the profile it had
  snapshotted before taking the lock, so a tick preempted between the
  snapshot and the lock committed its stale verdict after a fresher refresh
  had already flipped the state: the node demoted and re-promoted with no
  profile change, consumers saw back-to-back `EventSupernodePromoted`
  within a heartbeat or two, and every spurious flip signed and broadcast
  a SupernodeAnnounce/Revoke to every peer. The verdict and the transition
  now commit inside one lock hold — profile, session count and
  `supernodeActive` read as a single consistent snapshot — so a stale tick
  finds no transition and emits nothing.
- **Lazy announce covered non-mesh subscribers only by lottery.** A
  subscriber outside the topic mesh learns a payload id from an IHAVE
  naming it and nothing else. The publish-side announcement reaches DLazy
  of those peers by hash sampling — with replacement, so a hub fan-out (24
  subscribers, a 6-wide announce) leaves every payload a constant miss
  probability — and the heartbeat sweep, the safety net that exists to
  close that gap, sampled the same way: the same peers could be re-drawn
  tick after tick while one of them never saw an id before it aged out of
  the announce ring and became permanently unrequestable. The sweep now
  rotates a cursor over the sorted non-mesh subscriber list — DLazy peers
  per tick, advancing by the number served, so ceil(N/DLazy) ticks cover
  every subscriber exactly once — and announces twice DLazy recent ids
  instead of DLazy, so a payload keeps a recoverable window measured in
  multiple publish intervals, not one. Soak convergence is now a
  bounded-cover guarantee, not a draw.
- **IWANT cooldowns stood for envelopes that never left the node.** The 10s
  ask and serve markers were recorded before the send, so a failed enqueue
  — a full outbound queue, a session racing teardown — claimed an ask was
  in flight that was not: the next IHAVE naming the id found the stale
  marker and never re-asked, silencing the only recovery path a fresh
  payload has for the rest of a cooldown longer than most convergence
  budgets. A failed enqueue now rolls its markers back on both sides — the
  ask in `handleIHave` and the serve in `handleIWant`, each touching only
  the ids that attempt owned, so a concurrent delivery of the same id
  legitimately keeps its marker. The cooldown is a property of what was
  actually sent.

## [0.8.21] - 2026-09-14

### Added
- **MBRIDGE v1: a gateway from moss pub/sub to a Meshtastic-shaped outside
  network.** One moss leg, one Link leg, glued by a pump. The codec rides one
  moss message as 1..255 frames — a 46-byte header plus ≤191-byte chunks,
  the 237-byte DATA ceiling — with reassembly on the far side; the table maps
  Meshtastic node numbers to moss peer IDs, written only by explicit
  registration and swept by keepalive liveness (GW_KEEPALIVE every 60s, a 3x
  silence budget); the pump splices into the node's packet-callback chain in
  both directions with gateway-ID anti-loop; and `cmd/moss-bridge` runs the
  pump with graceful shutdown.
- **moss-lan: an opt-in virtual LAN product over the mesh core.** OS TUN
  drivers behind build tags — a real device on Linux, the utun kernel-control
  socket on macOS, stubs elsewhere; presence discovery, where participants
  heartbeat `{nick, peerID, virtualIP}` on the room's `lan:presence` topic
  and keep a TTL-swept NickTable; invite links as printable, QR-encodable
  `moss-lan://` strings over the core's room-invite crypto; and a `moss-lan`
  node + CLI (`create`/`join`). The core is consumed read-only.
- **The bridge's MQTT leg, spoken by hand.** MQTT 3.1.1 CONNECT/CONNACK,
  PUBLISH, SUBSCRIBE/SUBACK and PINGREQ/PINGRESP over one TCP connection,
  QoS 0 only — the paho dependency the project refuses to take is small
  enough to inline for the subset the pump needs. `tls://` broker URLs are
  rejected loudly rather than silently downgraded, and a fake broker drives
  the tests.
- **Windows TUN without cgo.** The wintun.dll ring-buffer adapter loads the
  DLL via LoadLibrary and speaks its procs through golang.org/x/sys/windows
  — the same calls wireguard-go makes. The DLL is not embedded: it ships
  beside the binary, `MOSS_WINTUN_DLL` overrides the path, and a missing DLL
  fails with a descriptive error rather than "not implemented".
- **TUN packets cross the bridge end-to-end room-sealed.** TunBridge seals
  each packet under the room AEAD at the near host; it then rides pump, Link
  (ciphertext inside MBRIDGE frames), the far pump and the real mesh publish
  path as a blob only a room-PSK holder can open.
- **A hundred-node star stand.** One root and 99 loopback-pinned leaves
  converge, then a burst of 10 publishes from the root reaches all 100 nodes
  in 0.48 s, at ~40 MB measured steady-state heap for the fleet.

### Changed
- **The GeoLite2 database is behind a `geoip` build tag, off by default.**
  Embedded it cost ~27% of the binary plus ~8 MB of RAM at the first lookup;
  default builds are now 4.6 MB lighter, and relay selection does not
  change: without the tag every Lookup degrades to "no location", which
  callers already treat as "no preference" — exactly as for private/unknown
  IPs. Build with `-tags geoip` to embed it again.

### Fixed
- **The 15s probe floor was dead code — a healthy peer was pinged every
  conn-tick.** `handlePong` zeroed `pingSentAt` on every pong, wiping the
  base `peerProbeIntervalFloor` counts from, so every connected peer was
  re-pinged on the ~1s maintenance pass: almost all idle-session traffic on
  a healthy mesh. The pong now re-bases the timestamp at its arrival — the
  prune scan gates on `pingPending`, so no expired-ping miss can be
  manufactured — and idle traffic drops 93%.

## [0.8.20] - 2026-09-14

### Changed
- **Telemetry is off by default.** v0.6.16 turned it on, putting background
  gossip on nodes that never asked for it; a plain node now joins none. Opt
  in with `telemetry.enabled=true` (DefaultConfig, docs/API.md).
- **Stat-delta gossip is bounded fan-out: O(N·F·hops), not O(N²).** A delta
  used to go to the whole mesh and every forwarder repeated that; it now
  reaches at most `GossipSub.D` peers per hop under a 3-hop budget.
- **No send path blocks the caller.** Outbound envelopes queue per peer,
  drained by dedicated workers, and `readPeer` dispatches through a per-peer
  queue of its own — one stalled peer costs its bounded queue and a counted
  drop, not a head-of-line block that stalls the read loop and takes the
  session with it.

### Added
- Visible drop counters in network stats: `stream_drops`, `udp_carrier_drops`,
  `udp_accept_drops`, `outbound_drops` — losses that were invisible before.
- **Scenario foundation: direct, isolation, streams, TUN, game, app.** A
  directed path (`SendToPeer` with path auto-select, a `TypeDirect` envelope, a
  `PeerRTT` getter, unified packet callback); isolation via PSK handshake
  opt-in and a peer allowlist, with relay and write size gates that save a
  session from an oversize frame; `StreamID` mux exposed with a latest-wins
  policy and `ResolveRoute`; a TUN virtual IP table and router over directed
  packets; a game profile at 20Hz with a binary snapshot codec, sequence
  filter and best-peer choice; and the app surface — 6 new FFI symbols (34
  total), Go parity, messenger events, documented API and Python bindings.
- **End-to-end secrecy, bearer PSK, TUN fragmentation and routing.** Published
  messages carry sender signatures verified on present, DMs are sealed E2E
  through the relay funnel, room invites use random keys. Bearers are gated
  by PSK on Veil and WebRTC handshakes, `DisallowPeer` revokes live sessions,
  and the allowlist is enforced on relayed register. TUN gains TFRG
  fragmentation with reassembly and an RTT-aware route table with
  longest-prefix match and a per-prefix cache.
- **Game v2, async FFI, crypto rotation, bootstrap, NAT, observability.**
  Game snapshot delta v2 with bitmask and AOI culling, plus a predictor hook;
  async directed sends in the FFI, with streams over relay fallback; identity
  re-derive checks and key rotation with grace; DHT probe fast-fail, tracker
  health skip and re-announce jitter; median port prediction, coord retry and
  parallel reachability; a drops metric and growth alerts in the debug plane;
  fuzz corpora across gossip/transport/tun/mesh and benchmarks with baselines.

### Fixed
- **Crash-free hardening across transport and mesh.** A 256KB data frame cap
  with counted drop, non-blocking sends in `finishDial` and `Close`, and the
  OOM and readLoop-freeze vectors closed. Gossip: announce GRAFTs throttled
  with `graftedAt` and `meshBlocked` gates, a serve-side IWANT budget mirroring
  the ask side, malformed-channel and nil-peer guards on inbound paths.
  Lifecycle: single-outcome MaxPeers overflow, relayed peer cap, accept
  backoff, Start queue reset, Stop relay cleanup, supernode revoke deadband,
  scoring and knownPeers wirings, NAT nil guards. Growth: scoring eviction and
  a TimeInMesh cap, a payload-free cache with bounded store and rings, a
  pubsub inverse index, overlay top-K Closest, knownPeers TTL and cap sweep.
- **Channel throughput, deterministic tests, bounded footprint.** A single
  writev per stream packet, scratch header reads, zero-copy multiplexer
  enqueue, scoring under RLock, an inverse-index NonMeshSubscribers, and
  hash/score-once sort comparators. Nine flaky tests fixed with frozen
  topologies, honest barriers and real margins; the CI main job runs at
  count=1 with a separate soak. Outbound/local queue teardown on
  disconnect/unsubscribe, cache/store/chain caps, the vestigial dispatch
  semaphore removed, and a pre-existing Stop drain deadlock fixed.
- **Marshal-once broadcast, AEAD caches, conn-tick merge.** `sendEnvelopeWire`
  carries pre-marshalled wire bytes, so the outbound queue holds ready wire
  and a fan-out marshals O(N)→O(1); a relay AEAD cache with a static re-check,
  and a room AEAD cache keyed by meshID with leave/rejoin invalidation. Obfs
  does a single rand.Read per datagram and conn-tick takes a single lock pass
  with scoring outside the lock; the pre-existing data race between Score's
  Total and SetApplicationScore is closed.
- **30-minute hangs in the overlay, stop and veil tests.** The overlay test
  fails fast on force-upgrade with an empty address under a 2s ceiling; the
  stop test registers its peer so the Stop sweep reaps the session, under a
  30s watchdog; veil retries the dial 3x with a fresh context for the Windows
  loopback race.
- **Steady-state heap cut via smaller queue and cache caps.** Gossip outbound
  queue depth 256→32 with an eager buffer per peer; relay AEAD cache cap
  1024→128 and the duplicate frame copy dropped; room AEAD cache cap 64→16.
- **`n.mu`/`outboundMu` AB-BA deadlock in the queue sweep.** The sweep
  snapshots peer ids under RLock, releases, then closes orphan queues under
  `outboundMu` alone — a single lock order.
- **A blocking overlay callback could wedge `Stop` on a soak repeat.** The
  callback is now non-blocking.

## [0.8.19] - 2026-07-29

### Added
- **One node can now hold several rooms.** A host that gives each conversation
  its own room had to start a node per conversation. Node identity is per
  process, so all of those nodes present the SAME peer id from different ports —
  a remote peer keeps one session per identity, closes the rest on arrival, and
  declines to dial the others at all because it already holds that id.

  Measured across three clients over three days: 33,715 sessions, 32,330 of them
  dead inside one second (95%), sustained at 205 / 131 / 113 discarded Noise
  handshakes an hour against only 6–8 distinct peers each. One identity appeared
  on 27 different ports within a single hour.

  New: `Moss_JoinRoom`, `Moss_LeaveRoom`, `Moss_SubscribeRoom`,
  `Moss_UnsubscribeRoom`, `Moss_PublishRoom`. A node is still born in one room
  and every room-less call still means that one, so nothing existing moves; a
  host that never joins a second room sees no difference. Treat a missing symbol
  as "older than v0.8.19".

  The crypto is untouched — same derivation, same HMAC topic, same AEAD seal.
  What changed is which key is selected, and that never needs guessing: a wire
  topic is an HMAC, so delivery reads the room off the subscription that created
  it rather than trying keys. Rooms stay isolated on one node, and **a joined
  room is byte-identical to the same room owned outright**, which is what keeps
  a consolidated client talking to every already-released one.

  A room that was never joined is refused (`MOSS_ERR_NOT_IN_ROOM`, -14) rather
  than quietly falling back to the node's own room — that fallback would publish
  where the intended peers are not listening and surface as lost messages hours
  later.

## [0.8.18] - 2026-07-29

### Fixed
- **Application delivery could stall the read loop, and the read loop takes the
  session with it.** Delivery to the application is a synchronous callback that
  decrypts and writes to disk. It was fed from a single shared queue drained by
  one goroutine, and `deliverLocal`'s send into it blocked. So a file transfer's
  chunks filled the queue, the send blocked, `readPeer` stopped reading, and the
  transport's 256-packet inbound buffer overflowed — discarding whatever arrived
  next. Measured on a live pair: `stream_drops = 36`, all on the default stream.

  Two symptoms, one cause: transfers that stick forever at 63% / 32% / 0%, and
  sessions dying at ~37s on a healthy link — the packets thrown away behind the
  stall include the pings a peer counts six of before giving up.

  Delivery now runs one queue and one worker per channel. A slow transfer on one
  channel can no longer delay control traffic on another, which is the only
  reason ordering needs to be per-channel rather than global, and the enqueue
  never blocks: a dropped message is a bounded, counted loss
  (`__local_delivery_dropped__`), a stalled reader is an unbounded and invisible
  one.

  The `dispatchSem` this replaces for that path was inert — one goroutine
  acquired and released it within a single iteration, so it never permitted any
  concurrency.

## [0.8.17] - 2026-07-28

### Added
- **`Moss_Version` — a host can now ask which moss it loaded.** Every host
  resolves this library by path at runtime (mosh from `moss-runtime/`,
  mosh-org from `--moss-lib`/`MOSH_ORG_MOSS_LIB`, the probe from beside the
  binary), so an old copy sitting next to a new host loads silently and shows
  up later as transport misbehaviour nobody attributes to the library. Nothing
  exposed the version before this: not the FFI surface, not `GetMeshInfo`.

  Release builds carry their tag, stamped by the release workflow via
  `-ldflags "-X main.buildVersion=<tag>"`; a library built any other way
  reports `"dev"` rather than claiming a version it cannot know. Callers should
  treat a missing symbol as "older than v0.8.17".

  New symbol only — no existing signature changed, so every current host keeps
  working untouched.

## [0.8.16] - 2026-07-28

### Fixed
- **A closing UDP session could kill the entire host process.** The listener's
  read loop and a session close run on different goroutines with nothing
  ordering them, so `enqueue` could pass its `closed` check and then send on a
  channel `Close` had just closed — `panic: send on closed channel`. Because
  moss is linked into its host as a shared library, that panic takes the whole
  application down rather than one session. Hit on an ordinary 120s probe run,
  no stress involved. `Close` now leaves `incoming` open: `closed` already ends
  `ReadPacket`, so this removes the window instead of narrowing it.

- **Topic rendezvous asked an empty routing table on 86% of every lookup.**
  Fleet telemetry over 14 days: with an empty table, 0 subscribers found in
  5,319 lookups; with 5+ contacts, 155 found in 714 and 90% of those reached
  the peer. The table was seeded only by the 30s republish pass while a DM goes
  looking within seconds of startup, so the first lookups always queried
  nothing. It now grows when a routable peer is learned.

- **A mesh full of strangers suppressed both discovery and grafting.** Grafting
  marks a peer in-mesh before it has claimed the channel, so a node with no idea
  who is on a topic filled its mesh with strangers and read as healthy until
  they answered PRUNE — measured at 16,933 inbound PRUNEs on one live pair.
  `ConfirmedMeshPeers` now decides in both places that consult the mesh:
  `maybeDiscoverTopicPeers` and `ensureTopicMeshMinimum`. The second mattered
  twice over — its slot count was `D - len(meshPeers)`, which is 0 once six
  strangers are in, so even a peer known to subscribe could never be grafted.
  Since publishing only reaches known subscribers, both ends published into the
  substrate and neither heard the other. After the fix on the same pair: PRUNEs
  16,933 to **0**, rendezvous attempts 3 to 12, avg contacts 0 to **7.78**.

### Added
- `overlay_publish` reports `seed_considered` / `seed_added` / `seed_rej_*`, so
  an empty routing table names the gate that emptied it. First reading: 2,189
  of 2,318 known peers rejected as unreachable — only public nodes are eligible
  hops, which is what makes the seeding window so narrow.
- `topic_key` on lookups and `topic_keys` on publishes, so both sides of a
  rendezvous can be lined up instead of assumed to agree. This retired the
  leading hypothesis for `found=0`: the two ends derive identical keys.

## [0.8.15] - 2026-07-27

### Fixed
- **`bind_interface` now reaches the sockets that were ignoring it.** It bound
  the mesh UDP listener, tracker HTTP/UDP and LAN discovery, and left the DHT
  socket, peer TCP dials and the reachability probe on the routing table. Under
  a VPN that split a node in two: the bound sockets spoke from the physical WAN
  while the rest left through the tunnel, so the node advertised two external
  addresses and its peers disagreed about which was real. Measured on a live
  session with a bypass configured, `in_prune` reached **12,940 in three
  minutes**; with the bypass off it was **138**.

  A DHT bind failure now stops the DHT rather than letting it announce the
  wrong address — best-effort means optional, not "any address will do".

### Notes
- **The inbound TCP listener is deliberately left unbound**, on `0.0.0.0`.
  `SO_BINDTODEVICE` on a listening socket refuses connections arriving over the
  tunnel, and on Windows `IP_UNICAST_IF` on a listener does nothing at all — so
  binding it is either harmful or pointless. Outbound TCP is covered by the
  bound dialer instead. The UDP listener is the opposite case and keeps its
  bind: one socket serves every destination, so it alone picks the source
  address.
- **PCP/NAT-PMP is not covered.** It reaches on-link gateways through its own
  plumbing, which does not carry the bind. A mapping granted by a VPN gateway
  remains a way to advertise a tunnel-side address.
- `TestNoUnboundSocketCallSites` walks `internal/` and fails when a socket is
  constructed somewhere that cannot honour the bind, with a reason recorded per
  exempt file. The failure mode is invisible at runtime — it surfaces days later
  as a peer with two addresses — so the invariant is checked where it is written.
- Also in this range, outside the library: the landing site was rebuilt, and CI
  now assembles release notes from the changelog plus the commits in the tag.

## [0.8.11] - [0.8.14] - 2026-07-17

Release hygiene only; no code changes in any of them.

### Changed
- **v0.8.3, v0.8.4 and v0.8.5 are retracted** in go.mod, so version selection
  skips them. They carry a session goodbye that tore down live links, and v0.8.4
  also shipped with a failing test suite. The tags stay published: deleting them
  would break every build that already resolved them, and the module proxy keeps
  them regardless. A retraction only takes effect once published in a version
  above the ones it retracts, which is what v0.8.11 is for.
- The changelog now carries an entry per released version, including 0.8.0 which
  had none, and says which releases were wrong and why. Ten releases went out in
  one night and three were not fit to use; a changelog that records only the fixes
  reads as though the line went smoothly.

### Notes
- Four versions for a documentation change is three too many, and the reason is
  worth writing down: each was tagged BEFORE its own changelog entry existed, so
  every release needed another one to describe it. The entry goes in the commit
  the tag points at — that is the whole discipline, and this range is what
  skipping it costs.
- v0.8.11's tag was briefly moved to a later commit and then put back. The proxy
  serves a published version immutably, so a moved tag makes git and `go get`
  disagree about what that version is; the correction shipped as a new version
  instead.

## [0.8.10] - 2026-07-17

### Fixed
- **A peer that connects and then never speaks was redialled forever.** The dial
  succeeding is not proof of a working path. A node drowning in its own
  announcement flood accepts the connection and then drops every ping sent to it,
  so the session died at six misses ~37s later — whereupon `removePeer` cleared
  the cooldown, the redial went out at once, succeeded again, and died again, the
  backoff never engaging because as far as it knew every connect had worked.
  Players felt that loop as entering a lobby on the fourth or fifth try. A session
  that dies on missed pings is now charged as the failed path it is; a clean
  disconnect still redials immediately, and any healthy session clears the
  history. Measured: sessions opened against nodes that behave this way fell from
  74 per six minutes to 17, and kept falling.

## [0.8.9] - 2026-07-17

### Fixed
- **A node now survives a peer that floods it, rather than trusting it not to.**
  v0.8.8 stopped this node FEEDING the flood; this is the other half. Requiring
  every peer to be well-behaved — or upgraded — before anyone is safe is a hope,
  not a design, and the same hole is open to a broken client or a malicious one.
  Handling an announcement costs an Ed25519 verification and the node's central
  lock, and `readPeer` dispatches synchronously, so ~900 a second is enough to
  stop the read loop outright. Announcement traffic is now charged against a
  per-peer token budget before any work is done on it, and the surplus dropped.
  The ceiling sits orders of magnitude above what a correct peer needs — a node
  announces itself about every 10s — so it bounds damage rather than setting a
  schedule. The budget lives on the peerConn, so charging it takes no shared lock:
  it must be cheaper than what it guards.

## [0.8.8] - 2026-07-17

### Fixed
- **Nodes drowned each other in announcements, and the packets they lost were
  pings.** This is the root cause behind lobbies taking forever to appear, joining
  on the fourth attempt, and mid-game freezes and desync.

  A relay with seven peers took 21,808 supernode announcements in two minutes —
  against 29 pings — while discarding 142,125 packets in a single minute, all on
  the stream it reads itself, at 2% capacity. When a node disagreed with an
  arriving announcement it forwarded its OWN view with the signature stripped; the
  signature covers the sender's claims, not ours, so the next hop could not verify
  it, kept its own value, and corrected us straight back. Two nodes disagreed
  forever, and every correction went to every peer they had.

  `readPeer` dispatches synchronously, so the flood stalled the read and the
  256-packet stream buffer silently dropped everything behind it. That is why
  sessions died at six missed pings with the connection perfectly healthy, and why
  both ends of one such link each reported receiving two packets while both were
  writing.

  An announcement we cannot vouch for is no longer re-told; a signed one is still
  relayed verbatim. Measured: `stream_drops` went from 1,937,107 climbing at
  ~200k/min to 0. Links where both ends run this build show zero six-miss deaths
  and a median session life of 632s, against 37s and 154 deaths in 221 sessions to
  nodes without it.

## [0.8.7] - 2026-07-17

### Fixed
- Announcement re-flooding is capped at one message per advertised peer per 10s.
  Aimed at the flood and did not stop it: the storm was inbound from nodes without
  the change, and capping what we forward cannot help a node already drowning.
  v0.8.8 fixes the cause; this stays as a backstop.

## [0.8.6] - 2026-07-17

### Reverted
- **The session goodbye from v0.8.3.** It tore down live links: a test that ran
  5/5 at a steady 16.17s went 0.2s / 7.3s / hang with it in. Disabling only the
  dedup-path farewells stopped the hangs; disabling all of them restored the
  16.17s exactly. It was also aimed at the wrong target — nothing was closing
  those sessions, their packets were being thrown away. A datagram carrier still
  has no teardown signal and that remains worth fixing, but not before the flood
  was.

### Added
- `in_<envelope_type>` counters. The drop counters proved a storm; these name what
  it is made of, which is what the fix depends on.

## [0.8.5] - 2026-07-17 — RETRACTED

Carries the v0.8.3 regression. Use v0.8.6 or later.

### Added
- `stream_drops_default` / `stream_drops_other`. Drops on the default stream mean
  the reader cannot keep up; drops elsewhere would mean packets arriving for a
  stream nothing ever reads. The totals cannot tell those apart, and the two need
  opposite fixes. (Answer: every one of them was on the default stream.)

## [0.8.4] - 2026-07-17 — RETRACTED

Carries the v0.8.3 regression, and was released with a failing test suite: the
release command chained on a pipeline whose exit status came from `tail` rather
than from `go test`. Use v0.8.6 or later.

### Added
- **`stream_drops`: the packets moss throws away.** A full stream buffer discards
  the packet and says nothing — the sender's `WritePacket` returns nil, the
  carrier delivered it, the connection stays up, and the packet ceases to exist.
  An overflow hook was already in the tree to notice this and nothing had ever
  installed it, so these drops had never once been counted. This is the counter
  that found the flood.

## [0.8.3] - 2026-07-17 — RETRACTED

Tore down live links. Use v0.8.6 or later.

### Added
- `peer_capacity_pct` / `relay_capacity_pct`, with their denominators. Counts
  alone cannot say whether the network has room: 8 peers is half-idle at
  MaxPeers=16 and wedged at MaxPeers=8. A node at 90% warns — it evicts an
  existing peer for every new one, so the mesh around it churns instead of
  growing. (First reading: 2%. The bottleneck was never capacity.)

### Fixed
- Config accessors took a value receiver, copying the whole struct and so reading
  every field in it: `AnnounceInterval()` was landing on `MaxPeers` and racing
  anything that touched it.

## [0.8.2] - 2026-07-17

### Fixed
- **The overlay never asked the nodes holding the record.** Every rendezvous the
  fleet ran — 205 of 205 — returned `found=0` while the record sat on a core node
  the whole time. Three faults compounded. The batch took the alpha nearest
  contacts without regard to sessions — the overlay speaks only over established
  ones, and XOR distance has nothing to do with who we can reach — so unreachable
  contacts consumed every slot. The round then gave up as soon as it learned
  nothing new, which is not Kademlia's termination rule: a lookup ends when the
  closest have all been ASKED, and instead a node queried three contacts of six,
  learned nothing new, and reported the channel empty without asking the three
  that had it. And alpha was queried sequentially, turning a 4s timeout into
  alpha x 4s per round — the measured 12s p95 and 20s worst case.

### Added
- `overlay_publish` reports how many nodes accepted a record. A lookup cannot tell
  "nobody is in this room" from "nothing was ever stored", which is how a dead
  layer stayed invisible.
- `session_end` names the far end, so both halves of one link can be joined. From
  inside one node "zero packets arrived" means both "they never sent" and "their
  packets never landed"; across both ends it does not.

## [0.8.1] - 2026-07-17

### Fixed
- **Failing dials were never spaced out.** `peerDials` was an in-flight marker
  wearing a cooldown's name — deleted the instant an attempt returned — so the
  cooldown check could never fire for a peer that failed, and the next maintenance
  tick redialled it ~1s later, forever, at a full HandshakeTimeout per attempt.
  The fleet spent 723 attempts x ~9.8s that way against peers it never once
  reached: 81% of every connect attempt made, against 165 that succeeded. The
  interval now doubles with consecutive failures, timed from when the attempt
  ENDED, and any success — direct or relayed — resets it. Trying direct first,
  always, is unchanged: an unreachable peer is still retried, capped at 5 minutes,
  because no path now is not no path ever.
- `Session.RemoteAddr()` is nil-safe. Reading through it took the node down on an
  ordinary disconnect.

## [0.8.0] - 2026-07-17

### Fixed
- **Both ends of a duplicate session could keep different halves of it.** A
  bootstrap race leaves each side holding two sessions in the SAME direction, so
  the direction rule could not separate them and each side silently kept whichever
  handshake finished first locally. When those choices diverged, the loser's half
  became a ghost: the far side wrote into a socket nobody read and dropped the
  peer six unanswered pings later. Duplicates are now decided by transport, the
  one fact both ends agree on.

  This was a real bug and it was not the one killing players — the sessions dying
  at ~38s had no duplicate to be judged against. The cause was found in v0.8.8:
  their packets were being silently discarded.

## [0.7.9] - 2026-07-16

### Added
- **Sessions count what actually arrives.** A UDP write succeeds locally whether
  or not anyone receives it, so "we sent six pings and got nothing back" proved
  nothing about which direction was broken. `inbound_packets` on `session_end`
  distinguishes a route that never carried anything from one whose replies are
  lost — and it is what later showed both ends of a link each receiving two
  packets while both were writing.

## [0.7.8] - 2026-07-16

### Fixed
- **The node redialled peers it already held.** Clients were opening ~1.7 sessions
  a second with ~95% dying instantly as duplicates the dedup closed on arrival.
  Players felt that storm of handshakes as multi-second stalls mid-game. The redial
  guard is now identity-first — if we hold a live session with this peer, do not
  dial it — while still sparing relayed peers, which must be allowed to upgrade to
  a direct path.

## [0.7.7] - 2026-07-16

### Fixed
- **The overlay was in the hot path, and it was the lag.** A Kademlia lookup was
  running inside `dialKnownPeer`, which fires per known peer on a cooldown measured
  in seconds — so its cost (up to alpha x the query timeout, ~12s) was paid again
  for every peer in the set. That is the stall players measured at ~12 seconds.
  Rendezvous belongs on the topic path, bounded by a per-topic cooldown, where
  nothing is waiting on it.

## [0.7.6] - 2026-07-16

### Added
- **Every session names the path that opened it** (`origin`: inbound TCP, dial,
  hole punch, Veil, WebRTC...). A session dying at zero seconds is a duplicate the
  dedup closed on arrival; when 95% of them do that, the path producing them is
  the one to fix, and naming it beats guessing.

### Fixed
- The overlay stopped draining its own routing table: a contact was evicted on its
  first timed-out query, so lookups queried three contacts and then reported
  `contacts=0`, having emptied the very table publishing also depends on. One
  timeout is not death.

## [0.7.5] - 2026-07-16

### Fixed
- **The overlay could not bootstrap.** A node now introduces itself with its signed
  SupernodeAnnounce on joining, so peers learn its capabilities from something they
  can verify — capabilities are never trusted from a plain peer announcement, so
  without this a fresh node was invisible as a core.

## [0.7.4] - 2026-07-16

### Fixed
- **A relay is a fallback, not a terminus.** A relayed session was being treated as
  the destination rather than as a stopgap, so a peer reachable directly stayed on
  the relay forever. moss must always try to work directly and fall back to a relay
  only in the last resort; connect and upgrade are now separate policies.

## [0.7.3] - 2026-07-16

### Fixed
- **Discovery no longer runs on the node's central mutex.** The overlay's routing
  table guards itself, so taking the node lock for a lookup put discovery traffic
  in the way of everything else the node does.

## [0.7.2] - 2026-07-16

### Fixed
- **Early NAT classification stole a public node's road to reachable.** With two
  vantage points the profiler finally woke up — and immediately upgraded Unknown to
  port_restricted_cone, which is poison this early: a public node starts Unknown and
  only reaches public once an inbound probe confirms it, by a path that fires solely
  from Unknown. Deployed to the fleet it turned every box into port_restricted_cone
  with `supernode_ready=false` and stopped the relays relaying; rolled back in ~2
  minutes. Only a symmetric verdict is adopted now — the one that needed two samples
  in the first place.

## [0.7.1] - 2026-07-16

### Fixed
- **A node could never classify its own NAT, so it kept punching at peers it
  could not reach.** Fleet telemetry showed every event carrying
  `observations=1` — never two — and ~89% of connect attempts failing with
  `no_relay_peer` at ~10s each. One cause, two leaks:
  - The gossip binding reply answers *"what is my dialable address"* with the
    observed host plus **the port the asker advertised about itself**. Right for
    advertising, worthless as evidence about a NAT: every peer hands back our
    own port, so the value is a constant. It reached the classifier anyway, and
    `appendObservation` collapsed each identical echo into one entry — leaving
    nothing to compare. Genuine observations (STUN, a port mapper, a peer's UDP
    observe, which does report what it truly saw) now inform classification; the
    echo only updates the address we advertise.
  - STUN returned on the first server that answered, so only one vantage point
    was ever sampled. Symmetric NAT is *defined* by the mapped port differing per
    destination — one sample has nothing to differ from. Two distinct servers are
    now compared within the round, deliberately not through the long-lived
    history, which would fold a cone NAT's two identical mappings back into one.

  Downstream this is what matters: `shouldPreferRelayBetween` suppresses a hole
  punch only when **both** ends are known symmetric, so an unclassifiable fleet
  never used it.

  Not fixed by simply reporting the observed port: over a TCP session that is an
  ephemeral source port, unrelated to the UDP mapping a punch needs. Feeding
  those in would make ports differ every time and classify everyone symmetric —
  trading "never detects" for "always wrong".
- **Relay selection guessed instead of asking.** `OpenRelaySessionAny` walked our
  own neighbours hoping one happened to also be connected to the target, ordered
  by a guess at geographic closeness — but a relay must be adjacent to **both**
  ends, and nothing ever said which node that is. `dialKnownPeer` now consults
  the overlay, where every node publishes its attachments under its own id, and
  dials the node the peer actually reports being attached to.

### Known gap
- A UDP session closed by duplicate-session dedup takes the peer-observe path
  down with it (`ObserveContext` requires one), so the bootstrap's TCP+UDP race
  creates a UDP session and then discards it — the churn behind the
  zero-length sessions the fleet reports. Classification no longer depends on
  that path, so this is now waste rather than breakage; fixing it properly means
  a transport-level observation session, not a patch to the dedup.

## [0.7.0] - 2026-07-16

### Added
- **Overlay: a Kademlia discovery layer, so sparse topics find each other.**
  The shared substrate gave moss one network that can grow, but the layers above
  it still assumed the small isolated mesh it replaced. Two of those assumptions
  are now false: subscription state travels exactly one hop, and a starved topic
  falls back to grafting whatever is connected. On a five-node network every
  peer was a topic-mate, so both held; on a shared substrate the peers around
  you are strangers who prune the graft, and the one node that shares your
  channel is somewhere you have no link to. A two-player topic therefore never
  formed a mesh at all — `Publish` returned `NO_PEERS` and the announcement went
  nowhere, which is what made game lobbies invisible to each other.

  A node now publishes, under the hash of each opaque room topic it subscribes
  to, a record naming the core nodes it is attached to; a starved topic resolves
  its mates through the same keyspace, dials one of their attachments, relays to
  them and grafts.

  - It is **discovery, not packet routing**. Every routing node is publicly
    reachable by definition and a NAT'd node can always dial one outbound, so
    once a lookup answers "B is attached to S" the path is A → S → B: two hops,
    always. Chained forwarding buys nothing.
  - Membership is **two-tier by physics**: a lookup cannot be delivered to a node
    nobody can dial, so only reachable nodes hold buckets and answer queries.
    NAT'd nodes are full clients of the overlay, never hops.
  - **Sized for the target, not today**: with a handful of core nodes every
    contact falls out of `Closest`, which is exactly a full mesh — the same code
    serves six nodes and six million, with no second flag day.
  - Keys derive from the **opaque room topic**, never the bare channel, so a core
    node holding a record still cannot tell which room or game it belongs to.
- **Per-attempt connectivity telemetry** — `nat_attempt` (how an attempt to reach
  a peer ended, why it fell back, whether the overlay found the peer),
  `topic_rendezvous` (what a lookup resolved vs. how much became reachable) and
  `session_end` (how long a session held, and whether it died on missed pings —
  sessions dropping at a flat interval is a NAT mapping timing out, and that
  should be a query rather than a night of reading logs). Every event carries
  `nat_type`, `mapped_port`, `ports_differed`, `observations` and `family`, and
  **no address**: the diagnostic value of an observed endpoint is entirely in the
  port's behaviour, and the IP would only make the dataset a map of who plays
  what from where. `ports_differed` is withheld on a single observation — one
  vantage point cannot tell symmetric from cone.
- `Node.AxiomEnabled` and `axiom_shipping` in `MeshInfoJSON`, so "configured" and
  "actually reporting" are distinguishable.

### Fixed
- **The FFI dropped the Axiom config, so no client has ever reported.** The sink
  is enabled inside the public `moss.NewNode`, but the FFI builds a node straight
  from `mesh.NewNodeWithIdentity`, and `mesh.ParseConfig` has no Axiom fields —
  so `axiom_token` and friends were parsed into nothing and discarded silently.
  Both desktop clients set that config and assume it works (gse says so in a
  comment); neither ever shipped an event, while the Go-native spores reported
  fine. The FFI now honours the same keys and enables the sink before the caller
  can `Start`, so even a first-start bind failure — the Wine/Proton case the sink
  exists for — is reported instead of dying with the node.

## [0.6.24] - 2026-07-17

### Fixed
- **Revert v0.6.22 + v0.6.23 — they broke NAT hole-punch, so two NAT'd clients
  could no longer see each other (gse_moss lobbies invisible).** Both changes
  removed the UDP session a node keeps with its bootstrap peers: v0.6.22's dedup
  closed it in favour of TCP, and v0.6.23 stopped opening it at all (TCP-first,
  no race). That session is load-bearing, not a redundant race:
  `ObserveContext` refuses without one (`errUDPObserveRequiresSession`), so
  killing it removes the UDP binding observations that feed `bindingHistory` →
  NAT classification stays `unknown` and `attemptHolePunch` cannot predict the
  peer's ports. A node with only a TCP session also has its *TCP* source port
  observed and gossiped as its endpoint, which is useless for UDP punching. Net
  effect: no direct P2P between NAT'd peers. This matters at any topology — a
  supernode-less mesh depends on hole-punch even more, having no relay fallback.
  Both commits chased a cosmetic per-peer reconnect churn that never actually
  cost connectivity (the affected node held 4-7 direct peers throughout), and
  traded real P2P for it. Bootstrap races TCP and UDP again, and duplicate-session
  dedup is back to the direction rule.

## [0.6.23] - 2026-07-16

### Fixed
- Bootstrap goes TCP-first to public seeds instead of racing UDP against it.

  Both of these were aimed at a symmetric-NAT flap and **both made things worse**:
  killing the UDP bootstrap session took `ObserveContext` down with it — it needs
  an established UDP session — so a node got no observations at all, could not
  learn its own mapping, and could not hole-punch. Players saw each other's
  lobbies disappear. Reverted in v0.6.24.

## [0.6.22] - 2026-07-16

### Fixed
- Duplicate-session dedup prefers the more reliable transport. See v0.6.23: this
  is the pair that broke hole-punching and was reverted in v0.6.24.

## [0.6.21] - 2026-07-16

### Added
- **Veil dialer integration — the mesh now bootstraps through the DPI-mask
  bearer, not just listens on it.** A node can list Veil-fronted relays in
  `veil.relays` (`{addr, cover_sni, pubkey}`); at startup it holds a masked
  "Reality" session open to each, redialing with capped backoff whenever one
  drops, so a client behind active DPI (e.g. RU TSPU) keeps a mesh foothold
  when its ordinary UDP/TCP paths are throttled. `pubkey` is the relay's
  X25519 Noise static key, from which the tunnel auth secret is derived — no
  secret is shared out of band.
  - Public `Config.Veil` (`VeilConfig`/`VeilRelay`) exposes the whole bearer
    (listener + dialer) to external consumers; previously only the internal
    config carried it.
  - New `Node.NoiseStaticPublicHex()` returns the key a relay operator pins in
    dialer configs — distinct from `PublicKey()` (the Ed25519 identity key).
  - Measured cost of the masked tunnel vs plain TCP over a real path: ~2%
    throughput (within noise, 92 vs 94 Mbit/s) and a one-time +20 ms connect
    for the TLS handshake. Verified end to end with trackers/DHT/LAN disabled
    so Veil was the sole bootstrap path: peer formed and gossip flowed.

## [0.6.20] - 2026-07-16

### Added
- Public `Config.DHTEnabled` (`dht_enabled`) so consumers can turn DHT off where
  it is unsafe, and a `MOSS_FORCE_RAW_UDP` env escape hatch to force the raw
  blocking-socket UDP path on Windows. Both default to current behaviour.

## [0.6.19] - 2026-07-15

### Added
- `SetMessageCallback` on the public `Node` — the Go API could set event and
  relay callbacks but had no way to receive pub/sub messages (the FFI already
  exposed it via `Moss_SetCallback`).

## [0.6.18] - 2026-07-15

### Added
- Public Axiom config (`axiom_token`/`axiom_dataset`/`axiom_endpoint`/
  `axiom_service`), wired before Start so the first bind failure is captured;
  public `LogEvent`; a periodic `node_stats` event (peer/supernode/relay counts)
  so a dashboard can chart network health, not just errors.

## [0.6.16] - [0.6.17] - 2026-07-15

### Added
- Opt-in Axiom error/log sink behind the FFI (`Moss_EnableAxiom`,
  `Moss_LogEvent`): a node ships nothing until a host enables it. moss forwards
  its own errors (listen/tracker/handshake/relay), attaching an anonymous node
  id and os/arch. One implementation in `moss.dll` serves every consumer.

### Changed
- Telemetry (the DP-noised, k-anonymous network layer) is now **on by default**;
  opt out with `telemetry_enabled=false`.

## [0.6.14] - [0.6.15] - 2026-07-15

### Added
- **Wine/Proton UDP fallback:** when the Go netpoller cannot bind a socket
  (older Wine/Proton, where IOCP association fails), moss falls back to a raw
  blocking Winsock socket; `ListenPair` binds UDP first and treats TCP as
  best-effort, coming up UDP-only when TCP cannot bind. A failed `Start` now
  returns a dedicated `MOSS_ERR_LISTEN_FAILED` and records the real OS error,
  exposed via the new `Moss_LastError` export.
- Explicit peer targets that bypass glare/dial-ranking, a `Moss_ConnectToPeer`
  export, and neutral dial ranking (v0.6.15).

## [0.6.13] - 2026-07-15

### Fixed
- **Relay-route leak:** a supernode's forwarding table was only pruned on peer
  disconnect or explicit teardown, so relayed pairs that vanished left routes
  behind forever (hundreds against a single live session). Route liveness is now
  tied to the session — refreshed by traffic, reaped when idle past the TTL.

## [0.6.12] - 2026-07-15

### Fixed
- **Connection glare between supernodes:** two publicly-dialable nodes each
  dialed the other, producing duplicate sessions that oscillated ~1–2×/s under
  latency. Dial initiation now follows the id ordering the dedup already uses —
  only the lower-id node dials when both ends are public.

## [0.6.11] - 2026-07-15

### Added
- `peer_details` in `MeshInfoJSON` (`{id, addr, relayed}` per connected peer), so
  a caller can check whether one specific counterpart is present rather than
  trusting a bare peer count (needed on the shared substrate).

## [0.6.10] - 2026-07-15

### Fixed
- **Client flapping:** peer/connection maintenance (score decay, prune,
  reconnect) was driven by the gossip heartbeat, so a fast heartbeat (e.g. a
  chat client's 250 ms) aged peers ~4× too fast and continuously flapped healthy
  connections. Maintenance now runs at ~1 s regardless of the heartbeat.

## [0.4.0] - 2026-06-30

### BREAKING

- **Wire-format flag-day:** all UDP datagrams are now obfuscated by a keyed
  scramble codec (ChaCha20-Poly1305; key derived from mesh ID + PSK). The
  wire format is **not** backward-compatible. An obfuscated node and a
  plaintext node cannot complete a handshake. Clients and relays must upgrade
  together.

### Added

- BitTorrent mainline DHT discovery source: nodes periodically re-announce on
  a dedicated UDP socket, giving tracker-independent peer discovery.
- Persistent peer cache (`peers.json` beside the identity file) for warm
  reconnect across restarts.
- Tracker `AnnounceAll` now returns as soon as any tracker responds with
  peers (grace window), instead of blocking on dead trackers.
- New config fields: `obfs_pad_max`, `dht_enabled`, `dht_port`,
  `peer_cache_max`, `peer_cache_ttl_sec`, `peer_cache_path`.
- Privacy-preserving, decentralized network telemetry (opt-in, off by default).
  Nodes gossip a per-epoch CRDT — HyperLogLog node count, DP-noised bandwidth,
  NAT/degree histograms — under an unlinkable per-epoch ephemeral id, producing a
  self-verifying, BLAKE2s hash-chained snapshot readable via the new
  `Moss_GetNetworkStats` FFI export. No collector, no trusted signer; integrity
  comes from reproducibility. New `telemetry` config block.
- `internal/observe` + `cmd/moss-wasm`: pure, wasm-safe client-side verification
  (hash-chain continuity, multi-gateway cross-check) and a deterministic topology
  *simulation* seeded by the epoch digest.
- `cmd/moss-gateway`: read-only HTTP/SSE server exposing the aggregate snapshot
  and digest chain for browser explorers (CORS, no addresses/identities).
- `explorer/` (Mossscan): self-hostable web app that verifies telemetry in the
  browser and renders node count, bandwidth, histograms, and the simulated tree.
- Browser runtime: `cmd/moss-node-wasm` runs a full Moss peer in the browser over
  WebRTC (Noise + gossip over a DataChannel via `transport.WebRTCConn` and
  `Node.StartWebRTC`/`AttachDataChannel`); `cmd/moss-signal` is a minimal SDP/ICE
  rendezvous relay; `web/mosh/` is a chat demo. WebRTC/ICE require a real browser
  to validate end to end.

### Changed

- Default tracker list refreshed: removed unreachable / deprecated hosts
  (`open.stealth.si`, `tracker1.bt.moack.co.kr`, HTTP opentrackr mirror);
  added `open.demonii.com`, `tracker.torrent.eu.org`, `open.tracker.cl`,
  `tracker.openbittorrent.com` HTTP mirror.

### Fixed

- Direct connectivity regression from the NAT reachability hardening: a node
  behind ordinary NAT with a stable port-forward (RFC1918 local + public
  reflexive address) was guessed to be CGNAT, which made peers skip hole-punch
  and wait for a relay that may not exist — breaking previously-working direct
  connections. The classifier no longer guesses CGNAT from address shape (it is
  indistinguishable from a port-forwarded host); genuine carrier NAT is still
  caught observationally (varying mapped ports → symmetric; RFC6598 local →
  CGNAT via Detect). Reachability still requires a real inbound probe, so the
  CGNAT-supernode fix below is preserved.
- CGNAT nodes were misclassified as `public` and promoted to supernodes. The
  v0.3.1 fix closed the `applyExternalObservation` shape path but two holes
  remained: `WithBindingObservations` still upgraded an `Unknown` profile to
  `public` + `PublicReachable` from a public *reflexive* address alone, and the
  hole-punch / `freshObservedUDPAddr` paths reach it without any inbound probe.
  A node behind carrier NAT (e.g. local `10.x`, WAN `188.x`) thus self-reported
  "open" and was made a relay it could not serve. `WithBindingObservations` no
  longer infers reachability from address shape; reachability comes only from a
  successful inbound probe, and a public reflexive address with a private local
  interface and no confirmed inbound reach is now labelled `cgnat`.

### Dependencies

- Adds `github.com/anacrolix/dht/v2 v2.24.0`. Its transitive
  `github.com/anacrolix/torrent` pin is a retracted pseudo-version; only the
  leaf packages `bencode`, `iplist`, `metainfo`, and `types/infohash` are
  used (not the retracted torrent storage code), so the build is safe.
  Re-tidy when `dht/v2` publishes a release off a non-retracted torrent base.

## [0.3.1] - 2026-06-03

### Fixed
- NAT reachability detection no longer infers public reachability from a single
  reflexive address. The v0.3.0 fast path upgraded any node with a
  global-unicast external address to `public` + reachable and skipped the
  inbound probe — but behind NAT the reflexive address is only the NAT's WAN IP,
  so NATed nodes self-reported "open" and looped on futile direct dials (peer
  flapping, rapid `peer_joined`/`peer_left`). `applyExternalObservation` now
  keeps the tentative `public` type but leaves `PublicReachable` to the actual
  inbound probe, and lets multi-destination binding observations classify
  `symmetric_nat` (regression tests added).

## [0.3.0] - 2026-06-02

### Added
- Public `moss` API package wrapping `internal/mesh` for external consumers (8c7fac4).
- Relayed pub/sub transport: gossip is tunnelled over relay sessions (f62a3f1).
- Opt-in binding to a physical NIC via `IP_UNICAST_IF` / `SO_BINDTODEVICE` / `IP_BOUND_IF` (8847514).
- High-throughput transport tuning (ec912d3).

### Changed
- NAT reachability hardening on bare metal and public hosts:
  - Preserve `TypeUnknown` in `WithExternalAddress` to avoid false `port_restricted_cone` (39e6824).
  - Fast-path upgrade `TypeUnknown` → `TypePublic` for global-unicast external addresses with consistent binding ports (f10b1de, 527d1d0).
  - Skip redundant reachability confirmation when the fast path already confirmed public reachability (2767f3a, 7e0507a).
  - Route the second STUN fallback through `applyExternalObservation` for correct binding history (bda5bf6).

### Fixed
- Relay session teardown + bandwidth-bucket race that intermittently dropped the first relayed payload (096b847).
- Context timer leak in the handshake/announce paths (`go vet` lostcancel) (59f2d4a).
- Bind HTTP tracker traffic to the selected NIC (76e8e7c).
- Guard stream close against an enqueue race (f107d35).

### Tests / CI
- Relax relay bandwidth test timeouts for slow/Windows CI (7cfd5c1, 2459bde).
- Accept `TypeUnknown` in the conservative reachability test (3fa4ba6).

[0.3.0]: https://github.com/redstone-md/moss/releases/tag/v0.3.0
