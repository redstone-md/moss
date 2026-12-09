# Automatic discovery and admission capacity

An idle client previously dialed tracker/directory candidates until it reached
`MaxPeers` (200 by default). An optimized standalone Mosh-shaped node reproduced
50–53 connections, mostly outgoing, even with no topic subscriptions. General
discovery announcements continued to consume bandwidth and signature work.

Automatic known-peer discovery, immediate tracker kicks and seed retries now
share a working goal derived from `max(DHigh, D, DOut, 1)` (12 by default).
Existing direct and relayed neighbors count toward it. Discovery replenishes
lost neighbors and reserves demand for `DOut` direct outbound connections, subject
to available eligible peers and the existing hard capacity. Candidate ranking,
host backoff and dial batch size remain intact.

Each pass spreads its dials: one per host, and none into a /24 (IPv4) or /48
(IPv6) that already holds `max_peers_per_subnet` (2 by default) sessions and
dials in flight, so an address block one party rents cannot fill the goal.
Repairs, probes, tracker seeds and kicks and relay upgrades take the same
spread. Anchors, static peer seeds and `ConnectToPeer` targets are spared
the subnet limit, and private, loopback and carrier-grade NAT addresses
belong to no subnet. A node that serves no one (no onion relay consent, no
active supernode role, not publicly reachable) also refuses a new inbound
or hole punched session past the limit; no existing session is closed. The
rule and its exemptions are stated once in
`internal/mesh/node_subnet_limit.go`.

Beyond the goal, discovery keeps repair quotas: a few direct sessions with a
kind of neighbor, whatever the neighbor count. The relay quota keeps two
relay-capable peers for the relay fallback. On a node that pins a fast relay
authority, the anchor quota keeps two anchors, consenting relays that authority
certifies, for onion rendezvous; an anchor is recognised by the certificate in
the advert it sends right after the handshake. A deficit takes the best known
candidates of its kind first, filling the slots ordinary growth would use and
past the goal when growth has none; plain candidates cannot use those repair
slots. Repairs may initiate despite public-peer ID ordering: the remote peer
can already have met its own goal and never dial us. Ordinary peers keep glare
avoidance.

Anchors are known only by their advert, and neighbors of older builds forward
none, so a node at its goal that knows no anchor it could dial probes. Each
dial pass (the known-peer pass, the seed pass and tracker kicks share one)
dials one peer or address the node never contacted, remembered among the last
1024, whether the dial answered or not. A probe that is no anchor after five
seconds is closed while the node is past its goal, so at most eight probes are
open at once and none becomes a permanent session. A full onion directory
evicts the adverts of peers the node holds no session with first, so a flood of
fresh adverts cannot hide the anchors it reaches.

The working goal is not a hard connection cap. Manual/retained contacts,
topic-provider lookup, configured static peers, LAN discovery and inbound
admission retain their existing paths and hard limits. No existing connection
is disconnected to meet the goal; only probes are closed. Inbound traffic, concurrent attempts and
explicit application demand can therefore leave more than 12 peers connected.
MaxPeers, directory capacity, wire/FFI contracts and timers are unchanged.

Selector regressions cover all three automatic paths, replenishment, inbound
and relay deficits, relayed neighbors, static seeds and hard capacity. Real
isolated nodes verify a retained absent contact becomes reachable beyond the
working goal and exchanges encrypted private-room and directed payloads both
ways. The same delivery checks cover new inbound/manual contacts. The existing
late-leaf relay regression exercises delivery without catalog-wide key gossip.

The architecture follows the separation of operational connection management
and hard safety limits described by [libp2p](https://github.com/libp2p/go-libp2p/blob/master/p2p/host/resource-manager/README.md),
without adding libp2p or a new public configuration field. Reusing Moss's degree
settings for the working goal is internal policy; GossipSub defines those
settings for per-topic meshes, not a global transport cap.


Automatic relay fallback also checks the current total neighbor count after the
initial direct attempt. Outbound/relay repair demand must not fund more logical
relayed neighbors: those satisfy neither direct quota. At the working goal,
new automatic relay fallback stops; existing sessions and explicit/provider
relay requests retain their paths. Below the goal, automatic fallback remains
available. A real TCP regression reproduces extra growth before this gate and
verifies both allowed fallback and explicit encrypted delivery afterward.
