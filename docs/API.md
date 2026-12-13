# Moss API Reference

This document describes the current public FFI surface exported by `cmd/moss-ffi`.

For packaging, lifecycle, callback/threading guidance, and JNI integration patterns, see [docs/SHARED_INTEGRATION.md](./SHARED_INTEGRATION.md).

## Build Outputs

Build Moss as a C-shared library:

```bash
# Linux
go build -buildmode=c-shared -o libmoss.so ./cmd/moss-ffi

# Windows
go build -buildmode=c-shared -o moss.dll ./cmd/moss-ffi

# macOS
go build -buildmode=c-shared -o libmoss.dylib ./cmd/moss-ffi
```

The generated C header is emitted next to the library (`moss.h` or `libmoss.h`).

## Lifecycle

### `Moss_Init`

```c
MossHandle Moss_Init(const char* mesh_id, const uint8_t* psk, const char* config);
```

Creates a node instance and returns an opaque handle.

- `mesh_id`: required UTF-8 mesh identifier. Use `global` — the standard public
  mesh maintained by the Moss developers — to join the shared network; choose a
  unique id only for a private, isolated mesh.
- `psk`: optional 32-byte pre-shared key; pass `NULL` for an open mesh.
- `config`: optional JSON config; pass `NULL` for defaults.

Returns a positive handle on success or a negative error code on failure.

### `Moss_Start`

```c
int32_t Moss_Start(MossHandle handle);
```

Starts listeners, bootstrap, maintenance loops, NAT profiling, and mesh operations.

### `Moss_Stop`

```c
int32_t Moss_Stop(MossHandle handle);
```

Stops the node, closes sessions, releases runtime resources, and invalidates the handle.

## Connectivity

### `Moss_SetActivityMode` (optional)

```c
int32_t Moss_SetActivityMode(MossHandle handle, int32_t mode);
```

Opt in at integration time: `0` requests active operation, `1` requests
economical waiting. Nodes default to active and existing consumers keep their
ordinary behavior. Requires Start; invalid handles return `-1`, unstarted nodes
`-3`, invalid modes `MOSS_ERR_ACTIVITY_MODE_INVALID (-15)`. Stop invalidates the
C handle. Invalid input does
not mutate the requested mode. Success accepts a desired mode asynchronously;
it does not promise a reachable carrier. Duplicate requests are idempotent.
Stop serializes with requests and remains destructive.

Even an initial active request explicitly opts the node into this lifecycle.
Foreground explicit targets with missing/refused paths may resolve identity
before retrying direct transport; healthy known direct paths retain their
existing startup behavior. Nodes that never call the setter keep their original
routing order.

Additive MeshInfo fields `activity_mode` / `requested_activity_mode` use
`active` or `waiting`. `waiting_reachability` uses `attaching`, `ready` or
`unavailable`; `waiting_attachment_count` counts physical carrier connections,
not end-to-end virtual peer sessions. Event `12` (`EventActivityModeChanged`)
reports these same four fields when their state changes. Poll MeshInfo after
callback loss. No existing event or error number changes.

Waiting preserves listeners, identity, callbacks, room subscriptions and host
state; it does not Stop/Start the node. Carrier `ready` does not assert pairwise
reachability. Request active before user-generated sends; a waiting recipient
can reply through the resulting session. Its own provider records refresh only
through its selected carrier. Detect a missing symbol as unsupported.
See [waiting mode](WAITING_MODE.md) for migration failures, bounded recovery,
stream restrictions and OS network-change handling. The Go wrapper exposes
`Node.SetActivityMode(ActivityActive|ActivityWaiting) error`.

### `Moss_NotifyNetworkChanged` (optional)

```c
int32_t Moss_NotifyNetworkChanged(MossHandle handle);
```

Inform a waiting node that the host's default network changed. Invalid handles
return `-1`, unstarted nodes `-3`; accepted hints return `0`. Ordinary nodes and
active mode accept a no-op without opting into waiting. The Go wrapper is
`Node.NotifyNetworkChanged() error`.

Hints share the existing attachment worker and coalesce to at most one immediate
check per five seconds, retaining one later check for a burst. An eligible hint
cancels an obsolete candidate handshake. Existing carrier probes determine
liveness; a healthy carrier, identity, rooms and sessions survive the hint.
The OS event never proves reachability or resets ordinary outage backoff.
Hosts observe their OS network changes and detect missing support in old libraries.

### `Moss_Connect`

```c
int32_t Moss_Connect(MossHandle handle, const char* addr);
```

Attempts an explicit direct connection to `host:port`.

This is optional. The runtime can still bootstrap and discover peers autonomously.

## Pub/Sub

### `Moss_Subscribe`

```c
int32_t Moss_Subscribe(MossHandle handle, const char* channel);
```

Subscribes the local node to a channel.

### `Moss_Unsubscribe`

```c
int32_t Moss_Unsubscribe(MossHandle handle, const char* channel);
```

Unsubscribes from a channel and sends `PRUNE` to current mesh peers.

### `Moss_Publish`

```c
int32_t Moss_Publish(MossHandle handle, const char* channel,
                     const uint8_t* data, uint32_t len);
```

Publishes a binary payload to a channel.

The current runtime uses:

- local flood publish to eligible direct peers
- GossipSub-style mesh forwarding
- `IHAVE` / `IWANT` replay for recent messages
- `IDONTWANT` suppression for larger payloads


## Rooms

Rooms let ONE node serve several conversations. A host that gave each
conversation its own room had to start a node per conversation, and node
identity is per process, so every one of those nodes presented the same peer
id from a different port — remote peers keep one session per identity and
closed the rest on arrival.

The room-less calls (`Moss_Subscribe`, `Moss_Publish`, ...) are unchanged and
still mean "this node's own room", so a host that does not care never sees
any of this. Callers older than this build simply lack the symbols; treat a
missing one as "this moss cannot share a node".

### `Moss_JoinRoom`

```c
int32_t Moss_JoinRoom(MossHandle handle, const char* mesh_id,
                      const uint8_t* psk, uint32_t psk_len);
```

Adds a room this node can subscribe and publish in, alongside the one it was
constructed with. Idempotent. `psk` may be `NULL` for an open room.

### `Moss_LeaveRoom`

```c
int32_t Moss_LeaveRoom(MossHandle handle, const char* mesh_id);
```

Drops a joined room's key. Subscriptions made in it stop resolving, so
anything still arriving for it is dropped rather than delivered. Callers
should `Moss_UnsubscribeRoom` first if they want the mesh told; this only
forgets the key. The node's own room cannot be left this way.

### `Moss_SetRoomPeerDiscovery` (optional)

```c
int32_t Moss_SetRoomPeerDiscovery(MossHandle handle, const char* mesh_id,
                                int32_t mode, const char* peer_ids_json);
```

Replaces discovery hints for a held room; empty `mesh_id` selects the default
room. Mode `0` (Automatic) requires `"[]"` and preserves ordinary discovery.
Mode `1` (KnownPeers) requires a nonempty JSON array of 64-digit hexadecimal
peer IDs, excluding this node. Invalid mode, IDs, null/malformed JSON or an
unjoined room return an error without replacing the previous policy.

KnownPeers skips that room's topic rendezvous/provider publication and
speculative GRAFTs to unrelated peers. The host must retain `Moss_ConnectToPeer`
requests for the full recipient set. After direct/relay attempts fail, that
existing target worker resolves opted-in recipients by their overlay identity
record, with the same cancellation and retry backoff. Unconfigured targets
retain their existing behavior. Substrate identity discovery, relays and
incoming subscriptions/messages continue. These are hints, never an ACL or an
authorization check. Use Automatic when the full recipient set is unknown.

Policies are process-local and forgotten on LeaveRoom. Returning to Automatic
wakes the existing overlay publisher immediately; an already-running bounded
publication can finish first. In-flight work and old provider records can remain
until completion/expiry. Older libraries lack this symbol: load it optionally
and retain Automatic when absent. The Go API is `SetRoomPeerDiscovery` with
`RoomDiscoveryAutomatic` / `RoomDiscoveryKnownPeers`.

### `Moss_HostAnonymousRoom` / `Moss_JoinAnonymousRoom` (optional)

```c
int32_t Moss_HostAnonymousRoom(MossHandle handle, const char* mesh_id,
                               const uint8_t* psk, uint32_t psk_len,
                               const uint8_t host_seed[32]);
int32_t Moss_JoinAnonymousRoom(MossHandle handle, const char* mesh_id,
                               const uint8_t* psk, uint32_t psk_len,
                               const uint8_t host_public_key[32]);
```

An anonymous room hides who takes part in it. The node runs the room under a
throwaway identity that never touches the keystore, with no public listener,
no discovery of its own and no work for the network. A host is found only
through records signed by the room's Ed25519 host key (`host_seed` is its
32-byte seed); a guest verifies them with `host_public_key` and reaches every
verified host through a relay at the core the record names. Other
participants and link holders learn neither a host's nor a guest's node id or
address unless they run a core the room uses (see
[Known limitations](KNOWN_LIMITATIONS.md#anonymous-rooms)), and guests never
see each other's traffic.

`Moss_SubscribeRoom`, `Moss_PublishRoom`, `Moss_UnsubscribeRoom` and
`Moss_LeaveRoom` work on the room as on any other; messages arrive on the
message callback with the remote throwaway key as sender. Peer events from the
room are not reported. `Moss_LeaveRoom` and `Moss_Stop` end the room and
`Moss_Start` does not restore it. Activity mode and network hints apply to it.

- A guest's publish returns `MOSS_ERR_NO_PEERS` until it reaches a host.
- A host's publish on a channel reaches every guest that subscribed to it,
  whether or not the host subscribed. Anyone holding the room name and PSK can
  join as a guest, so a reply meant for one requester must use a channel name
  only that requester knows, carried inside its request.
- Calling again with the same room, PSK and key returns `MOSS_OK`. A node
  without `anonymous_room_cores`, a different key or role, the node's own
  room, or a room joined with `Moss_JoinRoom` returns
  `MOSS_ERR_CONFIG_INVALID`; a stopped node `MOSS_ERR_NOT_STARTED`; a
  room that could not start `MOSS_ERR_INTERNAL` (see `Moss_LastError`).

Anonymous rooms attach only to the cores pinned in the node config,
`"anonymous_room_cores": ["host:port", ...]`, never to cores learned from the
network: anyone can announce itself as a core with an id next to a room's
record key. Hosts and guests meet at the pinned cores nearest the room's
record key (by a hash of each configured address), so every installation of an
application must pin the same list. Rooms stay attached and discoverable
while the node waits (activity mode waiting); a host room then keeps one core
instead of two. The pinned cores must run moss with
`fix(mesh): relay introduction ignores shared-IP colocation`: a room's
identity shares the device's public IP and cores, and older cores stop
relaying for an IP once it holds a few sessions there. Older libraries lack these
symbols. The Go API is `HostAnonymousRoom` / `JoinAnonymousRoom`.

### `Moss_SubscribeRoom`

```c
int32_t Moss_SubscribeRoom(MossHandle handle, const char* mesh_id,
                           const char* channel);
```

Subscribes the node to a channel inside a joined room.

### `Moss_UnsubscribeRoom`

```c
int32_t Moss_UnsubscribeRoom(MossHandle handle, const char* mesh_id,
                             const char* channel);
```

Leaves a channel inside a joined room.

### `Moss_PublishRoom`

```c
int32_t Moss_PublishRoom(MossHandle handle, const char* mesh_id,
                         const char* channel,
                         const uint8_t* data, uint32_t len);
```

Publishes a binary payload to a channel inside a joined room. The message
callback fires with the room's channel name; rooms carried in the envelope
are matched on the receiving side, so a message published to a channel the
node is subscribed to in that room arrives regardless of which mesh carried
it.

## Directed Payloads (DMs)

### `Moss_ConnectToPeer`

```c
int32_t Moss_ConnectToPeer(MossHandle handle, const char* peer_id);
```

Attempts an explicit direct connection to a peer by its hex-encoded public
key (64 chars), using known addresses for it — worth calling when reaching
one specific peer matters (e.g. a DM counterpart on the room-blind
substrate, which organic discovery would only ever reach by chance). The
registration survives disconnects and is dropped on `Moss_Stop`.

Repeated registrations share one in-flight direct-then-relay attempt. A caller
can wake an idle target immediately; a newly admitted address or Noise key
supersedes an obsolete attempt. Stop cancels and joins explicit workers.

The JSON/Go setting `explicit_retry_max_sec` / `ExplicitRetryMaxSec` optionally
enables exponential gaps after complete failures. Omitted or nonpositive keeps
the fixed gap `max(handshake timeout, heartbeat, 1s)`. Positive values cap the
growing gap, measured from completion, at the requested seconds (at most five
minutes and never below that base). Success clears failure history. Coalescing
applies to both policies: default retry intervals are preserved, while the old
overlapping start schedule is deliberately removed. This setting affects only
registered explicit targets, not address-based Connect or established streams.

### `Moss_SendToPeer`

```c
int32_t Moss_SendToPeer(MossHandle handle, const char* peer_id,
                        const uint8_t* data, int32_t len);
```

Delivers a directed payload to one peer: over the direct session when one
exists, else via the relay path with the same 5-second budget as
`Moss_RelaySendTo`. The receiver sees it through the packet callback
(`Moss_SetPacketCallback`), which also catches relayed payloads. The size
gate matches `Moss_Publish`'s (`security.max_message_size_bytes`); callers
wanting larger directed transfers must chunk.

Returns `MOSS_ERR_RELAY_FAILED` (-11) when neither path could deliver.

### `Moss_SendToPeerAsync`

```c
uint64_t Moss_SendToPeerAsync(MossHandle handle, const char* peer_id,
                              const uint8_t* data, int32_t len,
                              MossAsyncCompletionCallback cb);
```

The non-blocking form of `Moss_SendToPeer`: the same routing (direct
session first, relay fallback) and the same 5-second relay budget, but the
send runs on a detached goroutine and the outcome is reported through the
completion callback instead of the return value.

- The payload is copied before the call returns, so the caller may free the
  buffer immediately.
- Returns a job ID — never 0, never reused — or `0` when the call is
  refused up front (unknown handle, `NULL` peer, negative length, oversize
  payload, or `NULL` callback). A refusal never fires the callback.
- The completion fires exactly once, from a Go runtime thread, possibly
  concurrent with other callbacks. `result` is `MOSS_OK` (0) or
  `MOSS_ERR_RELAY_FAILED` (-11).
- Do not call `Moss_Stop` from inside the callback. Completion is NOT
  guaranteed after `Moss_Stop`: if the handle is gone when the send
  resolves, the callback is dropped rather than invoked on a torn-down host.

Callback signature:

```c
typedef void (*MossAsyncCompletionCallback)(uint64_t job_id,
                                             int32_t result);
```

### `Moss_RelaySendToAsync`

```c
uint64_t Moss_RelaySendToAsync(MossHandle handle, const char* peer_id,
                              const uint8_t* data, int32_t len,
                              MossAsyncCompletionCallback cb);
```

The non-blocking form of `Moss_RelaySendTo`: the explicit relay path with
the same 5-second budget, run on a detached goroutine. The same contract as
`Moss_SendToPeerAsync` applies: payload copied up front, job IDs never 0
or reused, completion exactly once from a Go runtime thread, dropped (not
fired) when the handle was stopped in between.

### `Moss_PeerRTT`

```c
int64_t Moss_PeerRTT(MossHandle handle, const char* peer_id);
```

Returns the last measured round-trip time to a peer in **nanoseconds** —
the same value the maintenance loop's ping/pong probes refresh and that peer
selection sorts by. Returns `0` when the peer is unknown or has not yet
been probed (zero RTT is also a legitimate sub-microsecond measurement on
loopback, but in practice treat 0 as "no sample yet"). Blocked (never
trampolines through a callback), so it is safe to call from a scoring
callback.

## Onion Routes

An onion route carries directed payloads to a peer through two or three
relays, so that the peer and the network do not learn the sender's address.
Every packet is a fixed-size (2114-byte) Sphinx packet built with
[lightning-onion](https://github.com/lightningnetwork/lightning-onion). Each
relay learns only the hop before and the hop after it, the target is the
innermost layer, and the sender never contacts the target. With two or more
relays no relay sees both ends. A route of one relay is refused for that
reason.

Relays are nodes whose owner opted in (`onion_relay.enabled`, off by
default, or `Moss_SetOnionRelay`). Every node floods an onion advert: its
public onion key, that consent and its declared operator
(`onion_relay.operator`, at most 64 bytes, empty for a node that is its own
operator; a longer one fails the node's creation), signed
by its identity key and stamped with when it was issued, without any
address. A sender builds routes from
the adverts it has learned, and a newer advert replaces an older one. A node
hands its own advert and the freshest relay adverts it knows to every peer
that opens a session with it, devices sharing one public IP included, and the
other fresh adverts only to those it shares its peer catalog with: at most 24
adverts, relays first and the others in what room they leave, so the clients
that joined last never hide the relays from a node that just started. Sending
and receiving need no consent. A relay without consent answers a packet with
a refusal instead of forwarding it, and a relay forwards at most
`onion_relay.max_bandwidth_kbps` KiB/s (256 by default, with one second of
burst) for everyone together, mailbox registrations included; beyond it it
answers that it is over its limit.

### `Moss_OpenOnionRoute`

```c
int32_t Moss_OpenOnionRoute(MossHandle handle, const char* peer_id,
                            int32_t hops, const char* relays,
                            int32_t timeout_ms);
```

Builds a route to `peer_id` and confirms it: the target answers a probe that
only it can open. Blocks for at most `timeout_ms`. On success the route
replaces any previous route to the peer.

- `hops` is the relay count, `0` for the default of 2, at most 3. Relays are
  drawn at random from consenting relays, the first one from relays this
  node is already connected to when there is one.
- No two relays of a route, picked or named, to a node or between
  rendezvous, are in one /24 (IPv4) or /48 (IPv6), judged by the address
  this node knows each relay at. Too few relays of distinct subnets fail the
  route with `MOSS_ERR_ONION_NO_ROUTE`.
- A route to a node id shows the sender that id, which any node can dial.
  Two ends that must stay hidden from each other meet at rendezvous instead
  (below).
- `relays`, when not `NULL` or empty, names the relays, as comma-separated
  hex ids in route order (2 or 3, distinct, neither end); a nonzero `hops`
  must then match their count, or the call fails with
  `MOSS_ERR_CONFIG_INVALID`.
  Each needs a known onion key. The relay itself enforces consent, so naming
  a node that did not opt in yields `MOSS_ERR_ONION_HOP_FAILED`.

Returns `MOSS_OK`, `MOSS_ERR_ONION_NO_ROUTE` (-16) when the directory cannot
build the route, `MOSS_ERR_ONION_HOP_FAILED` (-17) when a hop failed, or
`MOSS_ERR_ONION_TIMEOUT` (-18) when no answer came in time. For -16 and -17,
`Moss_LastError` says which hop failed and why, for example
`onion relay 2 of 2 unreachable` or `onion relay 1 of 2 refuses to relay`.
Hops count from 1; the target is hop `relays + 1` (`onion target
unreachable`).

### `Moss_SendOnion`

```c
int32_t Moss_SendOnion(MossHandle handle, const char* peer_id,
                       const uint8_t* data, int32_t len);
```

Sends one payload over the open route without waiting for delivery. The
target receives it through `Moss_SetPacketCallback` with the sender's id as
`sender_id`. The innermost layer, which only the target opens, carries that
id with the sender's Ed25519 signature over the target id and the payload;
the target drops a packet whose signature does not verify, so `sender_id` is
as trustworthy as on a direct session. The signature also lets the target
prove to others that the sender sent the payload.

The payload limit is 1786 bytes over 2 relays and 1721 over 3 (Go:
`MaxOnionPayload(relays)`); larger payloads return
`MOSS_ERR_MESSAGE_TOO_LARGE` (-5). Without an open route the call returns
`MOSS_ERR_ONION_NOT_OPEN` (-19). When a hop reports a failure, event 13
fires and the next send returns `MOSS_ERR_ONION_HOP_FAILED` (-17) and closes
the route; reopen it to continue. A relay that silently drops packets is not
detected.

### `Moss_CloseOnionRoute` / `Moss_OnionRouteRelays`

```c
int32_t Moss_CloseOnionRoute(MossHandle handle, const char* peer_id);
char*   Moss_OnionRouteRelays(MossHandle handle, const char* peer_id);
```

`Moss_CloseOnionRoute` forgets the route. `Moss_OnionRouteRelays` returns
the relays of the open route in route order as a JSON array of
`{"id","operator"}`, `[]` when none is open, or `NULL` for an unknown
handle; free it with `Moss_Free`. It is what a host shows when it says
whose nodes carry a call.

### Rendezvous

A route to a node id hides the sender, not the target. When neither end may
learn where the other runs (a call between people who do not trust each
other), each end opens a rendezvous, the way a Tor onion service waits at an
introduction point:

1. Each end registers a mailbox at a consenting relay it keeps a session
   with. The mailbox has a fresh Ed25519 id and a fresh onion key, used for
   nothing else, so no peer table, overlay record or onion advert names
   them. The relay is the one its last rendezvous used, while it still
   qualifies and was not retired.
2. The ends swap the addresses over a channel of their own.
3. Each end opens a route from its rendezvous to the other's: through its
   own relay, an optional middle relay, and the other end's relay, whose
   layer names the mailbox. That relay passes the packet down the session
   that registered the mailbox, marked as mailbox traffic, and never dials
   anyone for it. The end opens mailbox traffic only with that mailbox's
   key, never with its node's, so sending to a mailbox cannot test which
   node holds it.

Each end's relay sees that end and the next relay, never the other end. The
packets an end receives arrive under the other end's mailbox id, signed by
its mailbox key.

```c
char*   Moss_OpenOnionRendezvous(MossHandle handle, const char* avoid,
                                 int32_t distinct_operators, int32_t timeout_ms);
int32_t Moss_CloseOnionRendezvous(MossHandle handle, const char* address);
int32_t Moss_RetireOnionRendezvous(MossHandle handle, const char* address);
int32_t Moss_OpenOnionRendezvousRoute(MossHandle handle, const char* local,
                                      const char* remote, int32_t hops,
                                      int32_t distinct_operators,
                                      int32_t timeout_ms);
```

`Moss_OpenOnionRendezvous` returns the address to hand over,
`<mailbox>.<relay>.<key>` in hex, or `NULL` with `Moss_LastError` set; free
it with `Moss_Free`. `avoid` is the other end's address when it already has
one: its relay is never chosen, so no relay holds both ends' sessions, nor,
when this node knows that relay's address, a relay of its subnet, and with
`distinct_operators` set neither is a relay of the same operator.

`Moss_OpenOnionRendezvousRoute` builds and confirms the route from `local`
(an address this node opened) to `remote` over `hops` relays in all (`0` for
2, at most 3), all of distinct subnets among those whose address this node
knows, and of distinct operators when `distinct_operators` is `1`. It
refuses (`MOSS_ERR_ONION_NO_ROUTE`) when both ends wait at one relay or, as
far as it knows, in one subnet.
The route is then known by `remote`'s mailbox id, the first field of its
address: `Moss_SendOnion`, `Moss_OnionRouteRelays`,
`Moss_CloseOnionRoute` and event 13 use it, and `remote`'s packets arrive
under it. The payload limit is one byte below a route to a node id.
`Moss_CloseOnionRendezvous` forgets a mailbox; its relay drops the entry
with the session.

`Moss_RetireOnionRendezvous` is for a call that went silent: it closes a
rendezvous this node opened and retires its relay, which stops being the
relay later rendezvous return to and goes last for ten minutes, so the
rebuilt call meets at another relay when one is known. It returns
`MOSS_OK`, `MOSS_ERR_CONFIG_INVALID` for a `NULL` or malformed address, or
`MOSS_ERR_ONION_NO_ROUTE` for an address this node does not hold, which
retires nothing. A node holds at most 16 retired relays; past that the
retirement that ends soonest is dropped. Retiring never stops a rendezvous
from opening: with every relay retired, `Moss_OpenOnionRendezvous` waits
at the one whose retirement ends soonest and does not make it the guard.

`distinct_operators` is `0` or `1`; any other value, a malformed
`fast_issuer` or `tokens` (below) is refused with `MOSS_ERR_CONFIG_INVALID`,
or `NULL` from the calls that return an address, with the reason in
`Moss_LastError`.

### Fast relays

A fast relay is a consenting relay that sells capacity for Privacy Pass
tokens (RFC 9576, token type 2 of RFC 9578: blind RSA, so the relay cannot
tell whose token it holds). It pins one issuer in its config and names
that issuer's key id (SHA-256 of its encoded key, the id every token
carries) in its signed onion advert:

```json
"onion_relay": {"enabled": true, "fast": {
  "issuer_key": "<base64 Issuer Public Key, RFC 9578 §8.2.2>",
  "issuer_name": "<issuer name in the token challenge>",
  "pass_kbps": 1024, "spent_path": "/var/lib/moss/spent-tokens",
  "certificate": "<base64 certificate from the fast relay authority>"}}
```

Clients do not take a relay's word for it. They pin the fast relay
authority, an Ed25519 key the token issuer holds apart from its token key
(which signs any blinded message, so it would sign anyone a certificate):

```json
"onion_fast_authority": "<base64 of the raw 32-byte Ed25519 public key>"
```

and count a relay as fast only while its advert carries that authority's
certificate for it. The certificate is `expires || signature`: `expires`
in Unix seconds as 8 bytes big endian, and the Ed25519 signature over
`"moss-fast-relay-cert/v1\0" || relay node id (32 bytes) || issuer key id
(32 bytes) || expires`. A relay without one, with one for another node,
another issuer key or by another key, or an expired one, is a plain relay
to every client; a client that pins no authority trusts no fast relay.
Nodes flood the certificate with the advert whether or not they pin.

Tokens answer a challenge with that issuer name, no redemption context and
no origin, so a client fetches them before it knows its route.

```c
int32_t Moss_OpenOnionRendezvousRouteWithTokens(MossHandle handle,
    const char* local, const char* remote, int32_t hops,
    int32_t distinct_operators, const char* tokens, int32_t timeout_ms);
```

It opens a rendezvous route like `Moss_OpenOnionRendezvousRoute`, through
relays that advertise the tokens' issuer only, and pays each relay with one
token: `tokens` is the
comma-separated hex of exactly `hops` tokens (2 when `hops` is 0) in route
order. The probe carries each relay's token in that relay's layer with a
random pass id; the relay verifies the token, spends it once, and carries
every later packet naming that pass on `pass_kbps` (KiB/s, 1024 when zero;
a node with less than 3, one onion packet a second, fails to start).
The pass sits inside the relay owner's `max_bandwidth_kbps`, which caps all
onion traffic the relay forwards, tokened or not. A call holds two passes at
each of its relays, one per direction, so a fast relay needs at least two
passes of `max_bandwidth_kbps` (2048 at the default) for every call it
should carry at full rate. A relay whose owner limit is spent, or whose table of
passes is full, fails the hop with `over its bandwidth limit` before it
spends the token. A replayed token, one of another issuer, or a
pass the relay no longer holds (idle for 2 minutes, or the relay restarted)
fails the hop with the reason `refused the token`; the route then has to be
reopened with fresh tokens or without any. Tokens are spent even when a
later hop fails. Payloads over a fast route are capped by
`MaxOnionFastPayload`: 1750 bytes over 2 relays, 1667 over 3.

```c
char* Moss_OpenOnionFastRendezvous(MossHandle handle, const char* avoid,
    int32_t distinct_operators, const char* fast_issuer, int32_t timeout_ms);
```

A caller holding tokens opens its rendezvous with `fast_issuer`, the hex
key id its tokens carry (and that it pinned when it fetched them): it tries
relays advertising that issuer first, in random order, so the other end can
pay for a route that ends there. It tries three relays at most: when the
fast ones it tries fail, it may wait at another relay. A relay's
claim counts only for that issuer; `Moss_OpenOnionRendezvous`, and with it
every caller without tokens, gives fast relays no preference. Spent tokens are kept in `spent_path` when
set, so a restart refuses them too; without it they live in memory.

### `Moss_SetOnionRelay`

```c
int32_t Moss_SetOnionRelay(MossHandle handle, int32_t enabled,
                           int32_t max_bandwidth_kbps);
```

Applies the owner's relay consent (`0` or `1`) and budget in KiB/s (`0`
keeps the default) at runtime, and re-announces the node so senders learn
it. Returns `MOSS_ERR_CONFIG_INVALID` for other values.

The relay keeps the operator it was configured with.

The Go API is `OpenOnionRoute(peerID, OnionRouteOptions{Hops, Relays,
DistinctOperators}, timeout)` (with `DistinctOperators`, named or picked,
no two relays and the target share an operator; no two relays ever share a
subnet), `OpenOnionRendezvous`,
`OpenOnionRendezvousRoute`, `CloseOnionRendezvous`,
`RetireOnionRendezvous`, `SendOnion`,
`CloseOnionRoute`, `OnionRouteRelays`, `SetOnionRelay`,
`OnionRelay`, `Config.OnionRelay` and `Config.OnionFastAuthority`; failures are `*OnionHopError` (with
`Hop`, `Relays` and `Reason`), `ErrOnionNoRoute`, `ErrOnionTimeout`,
`ErrOnionNotOpen`, `ErrOnionPayloadTooLarge`, `ErrOnionAddressInvalid` and
`ErrOnionOptionInvalid`. A route kind refuses an option it cannot use with
`ErrOnionOptionInvalid` (`MOSS_ERR_CONFIG_INVALID` over FFI): a route to a
node id takes no `Tokens`, nor a `Hops` that differs from the `Relays` it
names, and a rendezvous route takes no `Relays`. Older libraries lack these
symbols.

## Streams

Streams are ordered per-stream channels. On a peer with a **direct**
session they are multiplexed over the transport mux; on a **relayed** peer
they ride the relay path under a small additive header (see below). The
transport reserves stream 0 (raw) and stream 1 (gossip) and rejects them
with `MOSS_ERR_CONFIG_INVALID`.

Stream ID convention across moss-based applications: 0–1 transport,
100–101 game-profile defaults, 200+ TUN, 300+ messenger app-data (e.g. 300
as the messenger default). All defaults are overridable per-app; only 0–1
are truly off-limits.

Direct is the fast path — no discovery, no dialing, no wrapping. Relay is
the fallback: `Moss_SendStream` on a relayed peer wraps the payload as

```
magic (4 bytes: 'M','S','s','1') || stream_id (4 bytes, big-endian) || data
```

and delivers it via the relay path (`Moss_RelaySendTo` semantics, same
5-second relay-session budget); the receiving side unwraps the header and
dispatches to the `Moss_OnStream` handler for `stream_id`, with the same
callback shape as the direct path. Streams therefore work on every peer,
relayed or direct.

Consequences of the wire format:

- The header reservation is 8 bytes per relayed stream payload. The size
  gate matches `Moss_Publish`'s (`security.max_message_size_bytes`) on the
  raw payload, as before.
- An application payload whose first four bytes happen to equal the magic
  is indistinguishable from a wrapped stream payload and gets misdispatched
  (dropped, or delivered to a stream handler). Applications speaking binary
  protocols over plain relayed DMs should not start their payloads with
  these bytes while stream fallback is in play.
- Registering any stream handler installs the FFI dispatch chain as the
  node's packet callback, so the legacy relay callback
  (`Moss_SetRelayCallback`) stops firing on that handle: mixing
  `Moss_SetRelayCallback` with relayed streams on one handle is
  unsupported. Non-wrapped relayed payloads forward to the packet callback
  when one is registered.

### `Moss_OpenStream`

```c
int32_t Moss_OpenStream(MossHandle handle, const char* peer_id,
                        uint32_t stream_id);
```

Makes sure a reader goroutine drains `stream_id` on the direct session with
`peer_id`, dialing the peer first if unknown. Returns
`MOSS_ERR_NO_PEERS` (-6) when the peer cannot be resolved. On a relayed
peer it returns `MOSS_OK`: nothing needs pre-opening there — the relay
session opens lazily on the first `Moss_SendStream` fallback, and the
handler registered with `Moss_OnStream` catches payloads from either path.

### `Moss_SendStream`

```c
int32_t Moss_SendStream(MossHandle handle, const char* peer_id,
                        uint32_t stream_id,
                        const uint8_t* data, uint32_t len);
```

Writes data to `stream_id` on the direct session with `peer_id`, spawning
the inbound reader for that stream if needed. Fast path: no overlay lookup,
no dialing — a hot loop must not stall on discovery. Use `Moss_OpenStream`
first for peers you have not connected to yet. Size gate matches
`Moss_Publish`'s. On a relayed peer this falls back to the wrapped relay
delivery described above; `MOSS_ERR_RELAY_FAILED` (-11) is returned only
when neither path could deliver.

### `Moss_OnStream`

```c
int32_t Moss_OnStream(MossHandle handle, uint32_t stream_id,
                      MossStreamCallback cb);
```

Registers the handler for `stream_id`; packets arrive on it from the moment
of registration (per-peer readers spawn as peers connect or send). Register
before sending traffic: the handler is snapshotted when a reader spawns, so
re-registering replaces the entry for future readers but does not
retro-fit already-running ones. Passing `NULL` returns
`MOSS_ERR_CONFIG_INVALID`; the runtime has no unregister — re-register with
a no-op handler instead of expecting to clear it.

The handler serves BOTH delivery paths: the direct-session mux and the
relayed fallback map. A relayed sender's payloads are unwrapped by the FFI
dispatch chain and routed to the same C callback with the same shape.

Callback signature:

```c
typedef void (*MossStreamCallback)(const char* peer_id,
                                   const uint8_t* data,
                                   uint32_t len);
```

## Callbacks

### `Moss_SetCallback`

```c
int32_t Moss_SetCallback(MossHandle handle, MossMessageCallback cb);
```

Registers the per-message callback.

Callback signature:

```c
typedef void (*MossMessageCallback)(const char* channel,
                                    const uint8_t* sender_id,
                                    const uint8_t* data,
                                    uint32_t len);
```

### `Moss_SetEventCallback`

```c
int32_t Moss_SetEventCallback(MossHandle handle, MossEventCallback cb);
```

Registers the event callback.

Callback signature:

```c
typedef void (*MossEventCallback)(int32_t event_type,
                                  const char* detail_json);
```

Current event IDs:

- `1` `EventPeerJoined`
- `2` `EventPeerLeft`
- `3` `EventSupernodePromoted`
- `4` `EventSupernodeRevoked`
- `5` `EventTrackerAnnounce`
- `6` `EventTrackerFailure`
- `7` `EventRelayMigrated`
- `8` `EventMessageDelivered` — *reserved, not dispatched by this runtime*
- `9` `EventMessageRead` — *reserved, not dispatched by this runtime*
- `10` `EventTyping` — *reserved, not dispatched by this runtime*
- `11` `EventPresence` — *reserved, not dispatched by this runtime*
- `12` `EventActivityModeChanged` — actual/requested mode and waiting carrier state
- `13` `EventOnionRouteFailed` — a hop broke an open onion route:
  `{"peer_id","hop","relays","reason"}` (see `Moss_SendOnion`)

Events 8–11 are pinned for the messenger layer but the mesh runtime never
dispatches them yet. Connection-level presence is already covered by
`EventPeerJoined`/`EventPeerLeft`; read receipts and typing indicators are
application-level concepts that live on top of directed payloads — hosts
that want them carry their own protocol inside the payload and emit their
own events. The values are pinned so every host agrees on the numbering
when that layer exists. Treat an unknown positive ID as a future event.

### `Moss_SetRelayCallback`

```c
int32_t Moss_SetRelayCallback(MossHandle handle, MossRelayCallback cb);
```

Registers the legacy callback for relayed data packets. Pass `NULL` to
clear.

Callback signature:

```c
typedef void (*MossRelayCallback)(const uint8_t* sender_id,
                                  const uint8_t* data,
                                  uint32_t length);
```

### `Moss_SetPacketCallback`

```c
int32_t Moss_SetPacketCallback(MossHandle handle, MossPacketCallback cb);
```

Registers the unified sink for directed payloads: it receives BOTH direct
packets (`Moss_SendToPeer` over a direct session) and raw relayed payloads.
The legacy relay callback still fires for relayed payloads while no packet
callback is registered. Pass `NULL` to clear.

On a handle that has ever registered a stream handler (`Moss_OnStream`),
the FFI dispatch chain owns this slot and forwards non-wrapped payloads
here; the ordering between the two calls does not matter. See Streams for
the chain's contract.

Callback signature:

```c
typedef void (*MossPacketCallback)(const uint8_t* sender_id,
                                   const uint8_t* data,
                                   uint32_t length);
```

### `Moss_SetScoringCallback`

```c
int32_t Moss_SetScoringCallback(MossHandle handle, MossScoringCallback cb);
```

Allows the host application to override per-peer score decisions used by:

- mesh candidate selection
- pruning
- opportunistic grafting
- relay candidate ranking

Callback signature:

```c
typedef double (*MossScoringCallback)(const uint8_t* peer_id,
                                      double base_score);
```

`peer_id` is the 32-byte public identity key.

### `Moss_SetKeyStore`

```c
int32_t Moss_SetKeyStore(MossKeyStoreLoadCallback load,
                         MossKeyStoreSaveCallback save);
```

Registers global identity persistence callbacks used by subsequent `Moss_Init` calls.

Callback signatures:

```c
typedef uint32_t (*MossKeyStoreLoadCallback)(uint8_t* buffer,
                                             uint32_t capacity);

typedef void (*MossKeyStoreSaveCallback)(const uint8_t* data,
                                         uint32_t len);
```

Behavior:

- if `load` returns a valid encoded identity, Moss reuses it
- otherwise Moss generates a new identity and calls `save`

## Diagnostics

### `Moss_GetMeshInfo`

```c
const char* Moss_GetMeshInfo(MossHandle handle);
```

Returns a JSON document describing the current node state. Current fields:

```json
{
  "mesh_id": "example",
  "listen_port": 41030,
  "peer_count": 3,
  "peers": ["10.0.0.10:41031"],
  "channels": ["alpha"],
  "nat_type": "unknown",
  "public_key": "hex-encoded-32-byte-key",
  "supernode_ready": false,
  "anchor_peer_count": 0
}
```

`anchor_peer_count` counts direct sessions with anchors, consenting relays
that the pinned fast relay authority (`onion_fast_authority`) certifies; it
stays 0 on a node that pins none.

### `Moss_GetPublicKey`

```c
const uint8_t* Moss_GetPublicKey(MossHandle handle);
```

Returns a newly allocated 32-byte public key buffer.

### `Moss_GetNATType`

```c
const char* Moss_GetNATType(MossHandle handle);
```

Returns the current NAT type string, for example:

- `unknown`
- `public`
- `full_cone`
- `restricted_cone`
- `port_restricted_cone`
- `symmetric_nat`
- `cgnat`

### `Moss_GetNetworkStats`

```c
const char* Moss_GetNetworkStats(MossHandle handle);
```

Returns a JSON document with the current **privacy-preserving, decentralized**
network telemetry snapshot, or `{}` when telemetry is disabled (`telemetry.enabled`
is `false`, the default).

The snapshot is computed from a gossiped CRDT, so every honest node converges to
the same values; the `epoch_digest` is reproducible and hash-chained to
`prev_digest`, letting any observer verify history without trusting a collector.
No field exposes a peer's address or stable identity. Detailed metrics are
suppressed until at least `k_anon` nodes contribute (`k_anon_ok`).

```json
{
  "epoch": 5829142,
  "node_count_estimate": 1284,
  "contributors": 47,
  "k_anon_ok": true,
  "bandwidth_in_total": 90431122,
  "bandwidth_out_total": 88210044,
  "nat_histogram": {"public": 12, "symmetric_nat": 20, "cgnat": 15},
  "degree_histogram": {"1-2": 9, "3-5": 22, "6-10": 16},
  "epoch_digest": "hex-blake2s-256",
  "prev_digest": "hex-blake2s-256",
  "chain_head": 5829141
}
```

- `node_count_estimate`: HyperLogLog cardinality (cannot enumerate members).
- `bandwidth_*_total`: DP-noised, per-epoch byte sums (omitted when `k_anon_ok` is false).
- `nat_histogram` / `degree_histogram`: aggregate distributions for topology
  *simulation* — no real edges or addresses are ever published.

### `Moss_Version`

```c
const char* Moss_Version(void);
```

Returns the version this library was built at, as a newly allocated string
(free with `Moss_Free`). Release builds carry their tag; anything else
reports `"dev"`.

A host loads moss by path at runtime, so nothing stops an old library from
sitting next to a new host — and the symptoms of that are transport bugs
the host cannot diagnose. This lets a host say which library it got instead
of guessing. Callers must treat a missing symbol as "older than v0.8.17".

### `Moss_LastError`

```c
const char* Moss_LastError(MossHandle handle);
```

Returns the human-readable reason for the most recent operation on this
handle that failed with a coarse error code — chiefly the underlying OS
bind error behind `MOSS_ERR_LISTEN_FAILED` (-13), which is what surfaces
when Go's netpoller cannot bind sockets under an older Wine/Proton.
Returns an allocated C string (free with `Moss_Free`), or `NULL` if the
handle is unknown. Call it before `Moss_Stop`, which removes the handle
from the registry.

### `Moss_EnableAxiom`

```c
int32_t Moss_EnableAxiom(MossHandle handle, const char* token,
                         const char* dataset, const char* endpoint,
                         const char* service);
```

Turns on the opt-in Axiom error/log sink. `token` is an ingest-only Axiom
token, `dataset` the target dataset, `endpoint` the Axiom base URL (`""` →
cloud default `https://api.axiom.co`), and `service` a host identifier
(e.g. `"gse-4576510"`, `"mosh-0.6.5"`). A node ships nothing until this is
called.

### `Moss_LogEvent`

```c
int32_t Moss_LogEvent(MossHandle handle, const char* level,
                      const char* kind, const char* message,
                      const char* fields_json);
```

Ships a structured event through the Axiom sink (no-op when disabled).
`level` is `"error"`|`"warn"`|`"info"`, `kind` a short slug, `message` free
text, and `fields_json` an optional JSON object of extra context (`""` for
none).

### `Moss_Free`

```c
void Moss_Free(void* ptr);
```

Frees memory returned by:

- `Moss_GetMeshInfo`
- `Moss_GetPublicKey`
- `Moss_GetNATType`
- `Moss_GetNetworkStats`
- `Moss_Version`
- `Moss_LastError`

## Error Codes

Current error codes:

- `0` `MOSS_OK`
- `-1` `MOSS_ERR_INVALID_HANDLE`
- `-2` `MOSS_ERR_ALREADY_STARTED`
- `-3` `MOSS_ERR_NOT_STARTED`
- `-4` `MOSS_ERR_INVALID_CHANNEL`
- `-5` `MOSS_ERR_MESSAGE_TOO_LARGE`
- `-6` `MOSS_ERR_NO_PEERS`
- `-7` `MOSS_ERR_TRACKER_FAIL`
- `-8` `MOSS_ERR_CONFIG_INVALID`
- `-9` `MOSS_ERR_OUT_OF_MEMORY`
- `-10` `MOSS_ERR_CONNECT_FAILED`
- `-11` `MOSS_ERR_RELAY_FAILED` — a directed send (or a relayed stream's
  fallback delivery) could not deliver over either path, direct or relay
- `-12` `MOSS_ERR_INTERNAL` — an internal precondition failed
- `-13` `MOSS_ERR_LISTEN_FAILED` — the OS refused the bind; call
  `Moss_LastError` for the underlying reason
- `-14` `MOSS_ERR_NOT_IN_ROOM` — the room was never joined on this handle
- `-15` `MOSS_ERR_ACTIVITY_MODE_INVALID` — activity mode must be active (0) or waiting (1)
- `-16` `MOSS_ERR_ONION_NO_ROUTE` — too few consenting relays, or no onion key
  known for a hop or the target
- `-17` `MOSS_ERR_ONION_HOP_FAILED` — a hop of the onion route failed;
  `Moss_LastError` names it and why
- `-18` `MOSS_ERR_ONION_TIMEOUT` — the target did not confirm the route in time
- `-19` `MOSS_ERR_ONION_NOT_OPEN` — no open onion route to this peer

## Config JSON

Top-level config schema:

```json
{
  "trackers": ["udp://tracker.opentrackr.org:1337/announce"],
  "announce_interval_sec": 120,
  "listen_port": 0,
  "max_peers": 200,
  "max_peers_per_subnet": 2,
  "static_peers": ["10.0.0.10:41030"],
  "anonymous_room_cores": ["198.51.100.7:41030"],
  "bootstrap_timeout_sec": 3,
  "gossipsub": {
    "D": 6,
    "D_lo": 4,
    "D_high": 12,
    "D_out": 2,
    "D_lazy": 6,
    "heartbeat_ms": 1000
  },
  "nat": {
    "upnp_enabled": false,
    "natpmp_enabled": false,
    "pcp_enabled": false,
    "supernode_min_uptime_sec": 300,
    "relay_max_bandwidth_kbps": 256,
    "relay_max_sessions": 50,
    "relay_session_ttl_sec": 1800,
    "hole_punch_attempts": 3,
    "port_prediction_enabled": true,
    "assume_public_reachable": false
  },
  "security": {
    "handshake_timeout_sec": 5,
    "max_message_size_bytes": 65536,
    "rate_limit_burst": 256000,
    "rate_limit_sustained": 64000
  },
  "transport": {
    "high_throughput": false,
    "stream_buffer_size": 0,
    "udp_buffer_size": 0
  },
  "telemetry": {
    "enabled": false,
    "epoch_sec": 300,
    "dp_epsilon": 1.0,
    "bandwidth_cap_bytes": 1073741824,
    "degree_cap": 256,
  },
  "masq": {
    "enabled": true,
    "cover_sni": "en.wikipedia.org"
  },
  "onion_relay": {
    "enabled": false,
    "max_bandwidth_kbps": 256
  }
}
```

Notes:

- omitting `trackers` uses the built-in default tracker set
- explicitly passing `"trackers": []` disables tracker bootstrap
- partial nested config objects are supported; unspecified fields fall back to defaults
- omitting the `masq` block keeps the masquerade ON (it is the default);
  pass `"masq": {"enabled": false}` to run the bare Noise transport
- `nat.assume_public_reachable` (default `false`; Go `Config.AssumePublicReachable`)
  makes the node treat itself as publicly reachable at its listen address
  without the inbound reachability probe, so it stores overlay records and
  relays like any confirmed core. It is meant for operators whose address is
  known to be public and for loopback test networks, for example a local core
  pinned in `anonymous_room_cores`. A node behind NAT that sets it advertises
  a core nobody can reach.
- `max_peers_per_subnet` (default 2; Go `Config.MaxPeersPerSubnet`) caps the
  neighbors in one /24 (IPv4) or /48 (IPv6). Automatic discovery dials no
  more into a subnet that holds them, sessions and dials in flight
  together, and a node that serves no one refuses inbound and hole punched
  sessions past it; a node that consents to onion relaying, is a supernode
  or is publicly reachable accepts them. Private, loopback and
  carrier-grade NAT addresses, anchors, `ConnectToPeer` targets, the
  relays a node reaches for its own onion routes and rendezvous, and dials
  to static peers or by `Connect` are not limited, and no existing session
  is closed. See [Known Limitations](KNOWN_LIMITATIONS.md).
- `onion_relay` (Go `Config.OnionRelay`) is the owner's consent to relay
  other people's onion traffic, off when omitted; see
  [Onion Routes](#onion-routes)

### Transport Tuning

The `transport` block controls per-session inbound queue sizes and
gossip overhead. Defaults (256-packet queues, full GossipSub control
traffic) suit chat- and discovery-style workloads where each peer
publishes at most a handful of messages per second.

For high-rate point-to-point streams (file transfer, game traffic,
media tunnels), set `high_throughput: true`. This applies the following
preset to the node, taking effect on the next `Moss_Start`:

- per-stream and per-UDP-session inbound queues grow from 256 to 65536
  slots, raising burst tolerance. Every queue is independently capped at
  4 MiB of payloads (each queued packet also charges its slice header),
  and a queue allocates nothing until its first packet arrives, so a high
  slot count no longer multiplies idle memory
- `IHAVE` and `IDONTWANT` gossip control broadcasts are skipped on
  publish, since they exist to amortize duplicate delivery in large
  meshes and add pure overhead in dense point-to-point topologies

`stream_buffer_size` and `udp_buffer_size` allow per-axis overrides when
the preset is too coarse — set them explicitly to choose the queue slot
count without enabling the full preset, or alongside
`high_throughput` to keep the gossip-overhead reduction while picking
custom queue sizes. Values <= 0 fall back to defaults / the preset. The
4 MiB byte ceiling applies whatever the slot count is.

Default is `high_throughput: false` so existing integrations keep
their original memory footprint.

### Telemetry (privacy-preserving network observability)

The `telemetry` block is **off by default**. When `enabled` is `true`, the node
joins a decentralized, gossiped CRDT that yields a self-verifying, hash-chained
snapshot of the network, readable via `Moss_GetNetworkStats`. There is no
collector and no trusted signer: integrity comes from reproducibility.

- `epoch_sec`: snapshot period. Each epoch is hashed and chained to the previous.
- `dp_epsilon`: differential-privacy budget for numeric metrics; smaller = more
  noise / stronger privacy. `<= 0` disables noise.
- `bandwidth_cap_bytes`: per-epoch per-node clamp that bounds DP sensitivity.
- `degree_cap`: per-node connection-count clamp.
- `k_anon`: detailed metrics (bandwidth sums, histograms) are suppressed until at
  least this many nodes contribute in the epoch.

Privacy properties: a node contributes under a per-epoch **unlinkable** id
(`BLAKE2s(epoch ‖ pubkey)`), never its address or public key; node count uses
HyperLogLog (cannot enumerate members); topology is exposed only as aggregate
NAT/degree histograms for client-side *simulation*, never as real edges.

### Masq (peer-to-peer Chrome TLS masquerade)

The `masq` block is **on by default** — Masq is opt-OUT. A node built from
the default config (or from JSON that omits the `masq` block) carries its
direct peer-to-peer TCP legs inside a **Chrome uTLS fingerprint** TLS
stream: outbound dials present a Chrome-shaped ClientHello aimed at
`cover_sni` (default `en.wikipedia.org`), and the listener answers with a
locally generated certificate, so the Noise session inside is
indistinguishable from ordinary HTTPS on the wire. A plain TCP ear is a
beacon an on-path DPI can fingerprint and reset; masking is the sane
default for every fleet that did not explicitly ask for less.

Unlike the Veil "Reality" bearer, Masq is purely peer-to-peer: no relays,
no splice target, no third party to run. Both peers must agree on the
`cover_sni` they shape their camouflage against — the default
`en.wikipedia.org` is chosen so two stock nodes interoperate without
coordinating anything.

To disable the masquerade (the bare Noise-over-TCP path), set:

```json
{ "masq": { "enabled": false } }
```

or, in the Go API, leave `moss.Config.Masq` unset and rely on the default,
or set an explicit `&moss.MasqConfig{Enabled: false}`. A node that opts
out can still talk to a masked peer only if that peer also opts out —
the masquerade replaces the plain TCP ear, so both ends of a direct link
must be in the same mode.

The air-gapped preset (`DefaultOfflineConfig`) keeps masq **off**: an
isolated site has no DPI to hide from, and TLS wrapping would only add
handshake latency and certificate overhead to loopback/LAN traffic that
was never going to leave the host.

## Current Examples

Example integrations live in:

- `examples/c_example`
- `examples/cpp_example`
- `examples/csharp_example`
- `examples/python_example`
- `examples/python_chat`
- `examples/rust_example`

The CI-style smoke coverage in `cmd/moss-ffi/main_test.go` currently compile-and-run tests:

- C
- C++
- Python
- C#

Rust is run when a valid Rust toolchain is configured in the environment.
