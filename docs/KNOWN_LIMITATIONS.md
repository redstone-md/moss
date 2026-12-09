# Known Limitations

This document exists to keep repository claims aligned with current runtime behavior.

## Runtime and networking

- NAT traversal is implemented pragmatically, but not every real-world NAT topology has the same success rate.
- Direct UDP paths are more sensitive to packet loss and jitter than relay fallback paths.
- Relay and NAT behavior are covered by tests, but large-scale public-network validation is still more limited than pure unit coverage.

### Reconnect and redial timing

- Explicit `ConnectToPeer` targets have one in-flight direct/relay attempt.
  Their default fixed retry gap starts at completion; `explicit_retry_max_sec`
  opts into exponential failure spacing. New registrations bypass a quiet
  cooldown and admitted route changes replace obsolete attempts. Ordinary
  discovery below has its own policy.

- After a failed dial, a peer is retried with exponential backoff (base
  `security.handshake_timeout_sec`, default 5s, doubling per consecutive
  failure, capped at 5 minutes) spaced across maintenance passes every ~3s.
  The practical floor for noticing a vanished path and re-dialing it is
  therefore ~3 seconds even on loopback-tast networks; a peer whose
  handshake itself times out costs the full `handshake_timeout_sec` per
  attempt before the retry is even scheduled.
- A session that dies on missed pings (six misses at the probe interval)
  is NOT redialled immediately — the failure counts against the backoff so
  the flap loop cannot repeat. Players see this as a lobby rejoin taking
  noticeably longer than the first join.
- The mesh-block cooldown from an inbound PRUNE has two tiers: ~2s when the
  PRUNE answers our own recent GRAFT (join choreography), 30s otherwise
  (`meshGraftRetryInterval`). A peer that refuses grafts stays locked out
  of topic mesh formation for that window, and GRAFT retries to ANY peer
  are throttled to once per 30s per channel.

### Neighbor subnets

- A node keeps at most `max_peers_per_subnet` (2) neighbors in one /24 or
  /48. The limit counts sessions, not people: peers behind one ISP NAT or
  one carrier's /24 share it. Discovery, tracker seed and kick dials and
  relay upgrades dial no more into a full subnet. A node that serves no one
  refuses an inbound or hole punched session past it, a contact's included
  unless the application asked for that contact (`ConnectToPeer`). Anchors,
  explicit targets, the relays a node reaches for its own onion routes and
  rendezvous, and dials to static peers or by `Connect` are not limited;
  the sessions of anchors and explicit targets take no room in their subnet.
  A node that consents to onion relaying, is a supernode or is publicly
  reachable accepts any number.
- Relayed sessions show no address of their own and are not counted: only
  the cap on relayed peers bounds them.
- It raises the cost of crowding a node's neighborhood; it does not stop a
  party with addresses in many subnets, and IPv6 /48s are cheap.
- An anchor is recognised by its advert. Until that advert arrives an
  anchor's inbound session counts against its subnet.
- A dial counts against its subnet while it is in flight and for one
  handshake timeout after it starts or fails, so a subnet whose dials fail
  is dialed a little less often.

### Publish and delivery semantics

- `Moss_Publish` returning `MOSS_OK` means the envelope was accepted and
  enqueued/broadcast to at least one peer — NOT that any remote peer
  received or will receive it. Enqueues are non-blocking by design: a peer
  whose outbound queue is full silently costs one redundant copy (gossip
  re-announce covers it later), and `MOSS_OK` is still returned.
- With zero mesh peers and zero subscribers on the topic, Publish returns
  `MOSS_ERR_NO_PEERS`; with at least one eligible target it returns OK even
  if that target's queue then drops the copy.
- The serve side of IWANT (answering a peer's request for cached payloads)
  is capped: at most 64 payload serves per request and one serve per
  message ID per peer per 10s. A large IHAVE fan-in that legitimately asks
  for more than 64 fresh messages in one window will be partially served;
  the rest must wait for the next cooldown window.

### Allowlist and transit behavior

- `Moss_AllowPeer` switches the node to strict admission on the FIRST call:
  configure the full set before/alongside Start. `Moss_DisallowPeer`
  removing the LAST entry does NOT re-enable open-substrate mode — an
  empty-but-present allowlist rejects everyone.
- The allowlist gates NEW registrations only, on every bearer (direct and
  relayed). An already-registered peer stays connected until it drops or
  `DisallowPeer` tears the session down; enabling strict mode does not kick
  existing peers.
- Relayed transit: a relayed session counts toward the relayed fan-out cap,
  and a refusal at the target (capacity or allowlist) tears the whole relay
  session down — the opener gets an honest failure, not a half-open session.
  Transit through a relay is available only when a relay-capable
  (public-reachable) peer is connected; there is no infrastructure relay.
- A relay introduces an endpoint to any recipient that is not graylisted,
  however many sessions share its public IP (a household, or a process with
  a second identity); the -5 per extra session colocation penalty still
  applies to gossip and peer selection, and `relay_max_sessions` bounds the
  load. Relays older than this rule required a non-negative score, so two
  sessions from one IP usually could not relay through them; positive mesh
  time or delivery scores sometimes offset the penalty.

### Directed payloads (DMs) and rooms

- `Moss_SendToPeer` to a peer with no live session falls back to the relay
  path with a 5-second budget; a DM therefore requires either a direct
  session or a reachable relay-capable peer. There is no store-and-forward:
  an offline peer misses the DM entirely.
- Receiving DMs in the unified sink requires `Moss_SetPacketCallback`;
  without it, relayed payloads fall back to the legacy relay callback and
  direct TypeDirect payloads are not delivered to any application callback
  at all.
- Room-invite flows require both sides on a DM-capable path (above); the
  invite envelope itself is sent like a DM.

### Anonymous rooms

Anonymous rooms hide participants from each other and from link holders, not
from the cores they use:

- **Cores.** A core a hidden node attaches to sees that node's IP and
  throwaway id. The node usually shares cores with its own node, so the core
  can link the two by IP. Someone who holds the room's link and also runs one
  of the host's cores learns the owner device's IP, and its stable id through
  the node's own sessions. A guest that walks several cores looking for the
  host record shows its IP to each, up to the four nearest.
- **Pinned cores.** Rooms use only `anonymous_room_cores`, so whoever runs
  those cores sees every participant's IP. A node without the list cannot
  host or join at all, and if every pinned core is down the room is
  unreachable; there is no fallback to cores learned from the network.
- **Presence.** Link holders see how many hosts are online, their throwaway
  ids and attachment cores, and when they come and go, within the 90 s record
  lifetime. A throwaway id lasts as long as the room is held.
- **Placeholder.** Every hidden node advertises the same RFC 5737 address, and
  cores list hidden nodes in peer exchange like any peer, so cores and their
  peers can tell that a peer is a hidden node, though not for which room.
- **Shared cores.** Hosts and guests meet only at a core both use: they
  attach to the pinned cores nearest the room's record key, as overlay records
  are never replicated, so installations with different pinned lists may
  never meet. Relays older than the shared-IP introduction fix
  refuse to relay for a device with several sessions at one core, which breaks
  both the room and the device's other relays through that core.
- **Reply channels.** Any guest that subscribes a channel receives what hosts
  publish there; a reply channel's name is its only protection.
- **Availability.** A link holder can crowd out host records (64 providers per
  key) or hold relay slots open. Both deny service; neither reveals anything.
- **Traffic analysis.** A host's core sees the timing and size of relayed
  requests.

### Onion routes

Onion routes hide the sender from the target and keep any single relay from
seeing both ends. They are not a mixnet:

- **Timing.** Packets are forwarded at once, without mixing, delays or cover
  traffic. Someone who watches the first and the last relay, or runs both,
  can match the two ends by timing and volume.
- **Subnets.** No two relays of a route are in one /24 (IPv4) or /48
  (IPv6), so one party renting an address block cannot hold both ends of a
  route. A relay's subnet is judged by the address of this node's session
  with it, else by the address the relay announced, which is its own word.
  The rule covers only relays whose address this node knows. Adverts carry
  no address: a relay it knows only by advert, as the other end's
  rendezvous relay usually is, is unconstrained, a relay at a private
  address shares a subnet with none, and a party with addresses in several
  subnets still gets both ends.
- **Operators.** A route is of distinct operators only when asked
  (`distinct_operators`), and an operator is what a relay declares
  (`onion_relay.operator`), like Tor's relay family. It keeps honest
  operators apart; one party running many relays under different names, or
  none, still gets both ends of a route through two of them.
- **Directory.** Onion keys and relay consent travel in flooded onion
  adverts, a new gossip type that older nodes neither read nor forward. A
  sender can only route through relays and to targets whose advert reached
  it; a new peer is handed the 24 freshest, and each node keeps 4096. Until a
  withdrawal reaches a sender, it may still pick that relay, which then
  refuses honestly. A node that pins a fast relay authority keeps sessions
  with two anchors, relays that authority certifies, beyond its neighbor
  goal, since neighbors of older builds pass on no advert. It dials anchors
  whose address it knows first; knowing none, it probes one peer per dial
  pass that it never contacted, holds at most eight probes and closes each
  that is no anchor after five seconds. Each peer is probed once, among the
  1024 it remembers, so on a network without reachable anchors the search
  ends when the candidates do. A node that pins no authority finds relays
  only through adverts its neighbors forward.
- **Reachability.** The last relay must already hold a session with the
  target or be able to dial it directly (with hole punching). A relay does not
  fall back to the relay path for the next hop, so a target behind a NAT no
  relay can punch cannot be reached over an onion route.
- **Silent loss.** A relay that drops packets without answering is not
  detected; only refusals, limits and unreachable next hops are reported.
  A host that notices a rendezvous call went silent can retire that
  rendezvous (`RetireOnionRendezvous`): its relay stops being the end's
  guard and goes last for a retirement window, so the rebuilt call lands
  elsewhere when another relay is known. Moss cannot tell whether the
  relay or the far end went silent, so each retirement redraws the guard
  on the host's evidence alone.
- **Replays.** Each node remembers the last 65 536 packets it peeled, in
  memory. An older replay, or any replay after the node restarts (its onion
  key is stable), is processed again: a relay that recorded a packet can
  deliver its payload to the target a second time, under the original
  sender's valid signature. Applications must reject duplicates themselves
  (DTLS-SRTP and MLS already do).
- **Sender's own node.** A route to a node id names that id to the sender,
  and any node id can be dialled, so it hides only the sender. Rendezvous
  hide both ends: no address names a node, and their ids appear in no table.
  Ordinary peer discovery still runs beside them; a node that learns
  another's id some other way can still dial it.
- **Rendezvous relay.** Each end's relay holds its session and so sees its
  address, as a Tor guard does. An end keeps its relay across rendezvous
  while the relay qualifies, so a peer cannot redraw it by calling again;
  a peer that runs relays can still wait for an end to land on one of them
  when its relay goes away or its host retires it. Nothing a peer sends
  retires a relay, but a peer that goes silent on purpose can lead a host
  that retires on silence to redraw. A retired relay is demoted, never
  excluded: with every relay retired an end waits at the one whose window
  ends soonest, without making it its guard, so a contact that stays
  silent cannot stop its calls. An end holds at most 16 retired relays;
  past that the window that ends soonest is dropped. Mailboxes live only
  as long as the registering session, and a relay holds at most 1024 of
  them.
- **UDP carriers.** An onion envelope is about 3 KB. On a datagram session a
  sender or relay moves the next hop to a stream carrier when it can, but
  until then packets ride IP fragments, which some paths drop.
- **Size.** Payloads are capped at 1786 bytes over 2 relays and 1721 over 3;
  every packet is 2114 bytes on the wire whatever it carries.
- **Fairness.** A relay's bandwidth limit is shared by all senders; one busy
  sender can use it up for the rest. At a fast relay a pass only caps its
  route inside that limit and reserves nothing, so unpaid routes can use up
  what paid ones would need.
- **Replies.** The limit counts forwarded packets and mailbox
  registrations, not the replies a relay passes back. Each reply answers one
  packet the relay admitted and charged, and is 292 bytes against the
  packet's 2114; dropping one over the limit would turn a named hop failure
  into a timeout at the sender.
- **Fast relays.** A relay is fast only with a certificate of the
  authority the client pins, so the claim is the authority's, not the
  relay's. Revocation is expiry: a certificate stays good until the time it
  names, whatever happens to the relay meanwhile, and a client with a wrong
  clock misjudges it. Each fast relay keeps its own spent set,
  so a token spent at one can still be spent once at another; operators
  that want one set across their relays must share it. A pass is named by
  a random id in every packet, which ties the packets of one route together
  at that relay, as the route's timing already does.
- **Fast relay capacity.** A fast relay holds at most 1024 passes at once
  and forgets one idle for 2 minutes; while all are taken it refuses new
  tokened routes as over its limit, without spending their tokens. Its spent
  set holds about 4 million nonces (1<<22, 128 MiB of file at most) and then
  refuses every token, spent or not, until the issuer key changes; issuers
  rotate keys well before that.

### TUN fragmentation edge cases

- Outbound IP packets between the MTU and the 64KB hard cap are fragmented
  (v2 "TFRG" frames) over the directed path; packets over the hard cap are
  dropped and counted, never sent. The hard cap matches
  `security.max_message_size_bytes` — lowering that config below 64KB
  makes some fragmentable packets undeliverable.
- Reassembly state is per (sender, fragID): two peers colliding on one
  32-bit fragID inside the 5s TTL window can corrupt each other's pending
  assembly (bounded by the 64-entry pending cap and per-assembly size cap).
- A coincidental application payload starting with the "TFRG" magic is
  indistinguishable from a fragment frame — an application whose payloads
  may start with those bytes must not share the packet callback with an
  attached intranet. Same residual-ambiguity caveat as IPv4's 0x4X
  classification.

## Specification parity

- The repository tracks [docs/SPECIFICATION.md](SPECIFICATION.md) with a practical v1 implementation.
- Some production-grade goals from the specification are only partially proven by automated tests and not by broad public telemetry.
- The 100-node load target in the spec's performance table is NOT exercised
  by any current CI stage: no Kubernetes cluster or container fleet is
  provisioned by the repository (see "Testing scale" below). Largest
  automated topologies are 25 nodes (loopback) and 201 nodes (memory
  footprint gate).

## Testing scale

- CI validates correctness first; it is not a substitute for sustained long-running load tests.
- The nightly mesh `-race` sweep and the sustained load soak
  (`TestTwentyFiveNodeLoadSoakSustainsPublishing`, minutes-long window)
  exist precisely because per-push CI stays fast; a failure there is a real
  finding, not a flake to re-roll.
- Infrastructure-backed scenarios (Docker + `tc` latency/loss simulation,
  `mininet` topologies, Kubernetes fleets, AFL) described in
  [SPECIFICATION-OPERATIONS.md](SPECIFICATION-OPERATIONS.md) §10 are
  planned tooling, not present repository capabilities. No 100-node test
  stand exists today — this is a known gap, tracked as planned work.

## Performance and scale

- Benchmarks exist, but public support guarantees for every network environment are intentionally conservative.
- The steady-state heap gate (201 nodes, ~80MB baseline, fail at +20%) is
  CI-runner-specific: allocator behavior varies by platform, so the
  baseline may need re-anchoring (MOSS_HEAP_BASELINE_MB) when the runner
  image changes — never widen the growth margin to make a regression pass.
- Default per-session inbound buffers (256 slots) target low-rate
  chat/discovery workloads. Sustained bursts above ~1k packets/sec per
  peer can hit the silent-drop threshold of the receive queues; opt
  into `transport.high_throughput` (see [API.md](API.md)) to raise the
  slot count and skip gossip control overhead for streaming use cases.
  Every queue stays capped at 4 MiB of payloads, so a burst larger than
  that still drops rather than growing with the slot count.

## Client applications

- `MOSS` is the runtime and shared-library repository.
- Desktop chat UX now lives in [MOSH](https://github.com/redstone-md/mosh), which evolves separately.
