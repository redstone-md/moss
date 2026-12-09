package mesh

import (
	"encoding/json"
	"time"

	"github.com/redstone-md/moss/internal/inspect"
	"github.com/redstone-md/moss/internal/transport"
)

// DefaultMeshID is the standard public room. In the two-layer model a mesh id
// is a *room*: an application-level pub/sub namespace, NOT a connectivity
// boundary. Connectivity, discovery, NAT-traversal and relaying all happen on
// the shared substrate identified by NetworkID (below), regardless of room.
const DefaultMeshID = "global"

// DefaultNetworkID identifies the shared substrate every Moss node joins: the
// swarm used for peer discovery, the Noise handshake binding, the wire
// obfuscation key, and relay-session context. Every node — client, spore,
// gateway — lives on the same NetworkID so any peer can discover, connect to,
// and relay for any other peer independent of which room (mesh id) it is in.
// Override only for an isolated testnet or a hard fork of the whole network.
const DefaultNetworkID = "moss/1"

var defaultTrackers = []string{
	// International trackers (broadly reachable). A node announces to all of them,
	// so any two peers only need ONE tracker both can reach to find each other.
	"udp://tracker.opentrackr.org:1337/announce",
	"udp://open.demonii.com:1337/announce",
	"udp://tracker.torrent.eu.org:451/announce",
	"udp://open.stealth.si:80/announce",
	"udp://tracker.qu.ax:6969/announce",
	"udp://open.demonoid.ch:6969/announce",
	"udp://tracker-udp.gbitt.info:80/announce",
	"udp://tracker.dler.org:6969/announce",
	"udp://exodus.desync.com:6969/announce",
	"udp://tracker.openbittorrent.com:6969/announce",
	// Russia / CIS hosted trackers — reachable from RU networks where the common
	// international trackers are frequently blocked or time out. These are hosted
	// inside RU/CIS (ISP retrackers / RU portals), not RKN-blocked pirate sites.
	"udp://retracker.hotplug.ru:2710/announce",
	"udp://tracker.playground.ru:6969/announce",
	"udp://retracker01-msk-virt.corbina.net:80/announce",
	// HTTP fallbacks (some networks pass HTTP but drop UDP)
	"http://retracker.hotplug.ru:2710/announce",
	"http://tracker.openbittorrent.com:80/announce",
}

var defaultSTUNServers = []string{
	"stun.l.google.com:19302",
	"stun1.l.google.com:19302",
	"stun2.l.google.com:19302",
	"stun3.l.google.com:19302",
	"stun4.l.google.com:19302",
	"stun.cloudflare.com:3478",
	"stun.f.haeder.net:3478",
	"freestun.net:3478",
}

type Config struct {
	// NetworkID selects the shared substrate (discovery swarm + handshake
	// binding + relay context). Empty means DefaultNetworkID. Only set this to
	// run an isolated testnet; a normal deployment leaves it empty so it joins
	// the one public substrate. This is NOT the room — that is the meshID
	// passed to NewNode.
	NetworkID           string   `json:"network_id"`
	Trackers            []string `json:"trackers"`
	AnnounceIntervalSec int      `json:"announce_interval_sec"`
	AnnounceJitterSec   int      `json:"announce_jitter_sec"`
	ListenPort          int      `json:"listen_port"`
	MaxPeers            int      `json:"max_peers"`
	// MaxPeersPerSubnet caps the neighbors in one /24 (IPv4) or /48 (IPv6)
	// that automatic discovery dials and, on a node that serves no one,
	// that inbound admission accepts; zero means the default, 2. Private and
	// loopback addresses and anchors are not counted.
	MaxPeersPerSubnet int      `json:"max_peers_per_subnet"`
	StaticPeers       []string `json:"static_peers"`
	// AnonymousRoomCores pins the cores ("host:port") anonymous rooms attach
	// to; nothing learned from the network is ever used instead. Anyone can
	// announce itself as a core with an id next to a room's record key, so
	// without this list HostAnonymousRoom and JoinAnonymousRoom are refused.
	AnonymousRoomCores  []string `json:"anonymous_room_cores"`
	BootstrapTimeoutSec int      `json:"bootstrap_timeout_sec"`
	// ExplicitRetryMaxSec opts into exponential offline-target retries (0 keeps fixed gaps).
	ExplicitRetryMaxSec int  `json:"explicit_retry_max_sec"`
	LANDiscoveryEnabled bool `json:"lan_discovery_enabled"`
	LANDiscoveryPort    int  `json:"lan_discovery_port"`
	LANDiscoveryMS      int  `json:"lan_discovery_ms"`
	// BindInterface forces outbound UDP packets through a specific NIC,
	// overriding the host routing table. Accepts either an interface name
	// ("Ethernet 2", "en0") or a numeric index ("3"). Empty value disables
	// the feature and lets traffic flow through whatever the OS chooses —
	// which, when a VPN is active, is the VPN tunnel.
	//
	// SECURITY: turning this on bypasses any VPN the user has configured,
	// exposing the host's real IPv4 source address to peers, trackers, and
	// STUN servers. The Mosh frontend gates this behind an explicit toggle
	// with a privacy warning and is responsible for never enabling it
	// silently. See docs/bind-interface.md for the threat model.
	BindInterface   string          `json:"bind_interface"`
	GossipSub       GossipSubConfig `json:"gossipsub"`
	NAT             NATConfig       `json:"nat"`
	Security        SecurityConfig  `json:"security"`
	Transport       TransportConfig `json:"transport"`
	ObfsPadMax      int             `json:"obfs_pad_max"`
	DHTEnabled      bool            `json:"dht_enabled"`
	DHTPort         int             `json:"dht_port"`
	PeerCacheMax    int             `json:"peer_cache_max"`
	PeerCacheTTLSec int             `json:"peer_cache_ttl_sec"`
	PeerCachePath   string          `json:"peer_cache_path"`
	Veil            VeilConfig      `json:"veil"`
	Telemetry       TelemetryConfig `json:"telemetry"`
	// OnionRelay is the owner's consent to relay other people's onion
	// traffic. Off by default: a node then never forwards an onion packet and
	// never advertises itself as a relay. Sending over onion routes and
	// receiving at the end of one need no consent.
	OnionRelay OnionRelayConfig `json:"onion_relay"`
	// OnionFastAuthority pins the key, base64 Ed25519, that certifies fast
	// relays: an advert counts as fast only with that key's certificate for
	// the relay and the issuer it names. Empty trusts no fast relay.
	OnionFastAuthority string `json:"onion_fast_authority,omitempty"`
	// MasqConfig carries direct peer connections inside Chrome-shaped TLS
	// masquerading: every TCP dial and listener accept is carried inside
	// a uTLS stream whose ClientHello carries the Chrome fingerprint
	// aimed at CoverSNI, with the Noise session running inside. Unlike
	// Veil it is peer-to-peer — no relays, no Reality splice, no extra
	// infrastructure: a node needs only its peers' addresses. ON by
	// default (DefaultConfig masks every node; plain Noise requires an
	// explicit {"masq":{"enabled":false}} opt-out).
	MasqConfig MasqConfig `json:"masq"`
	// Debug opens the loopback debug plane MossScope attaches to: a structured
	// event bus, a ring buffer of recent history, and a WebSocket. It is OFF by
	// default and refuses any non-loopback bind address, because a debug session
	// carries exactly what the telemetry layer works to hide — peer identities,
	// addresses, message ids. See internal/inspect.
	Debug inspect.Config `json:"debug"`
}

// OnionRelayConfig is a node's onion-relay consent and its budget for it.
// MaxBandwidthKBPS caps the onion packets the node forwards for everyone,
// in KiB per second with up to one second of burst; zero means the default.
//
// Operator names who runs the relay, so a route can avoid two relays of one
// operator. It is self-declared, like Tor's relay family: it keeps honest
// operators apart and proves nothing about a dishonest one. Empty means the
// node is an operator of its own.
//
// Fast, when set, makes the relay a fast relay: it advertises so and gives a
// route that redeems a token of the pinned issuer a pass of its own, inside
// MaxBandwidthKBPS. A call holds two passes at each relay of its route, one
// per direction, so a fast relay needs a MaxBandwidthKBPS of at least two
// passes for every call it should carry at full rate; its untokened routes
// share that same limit.
type OnionRelayConfig struct {
	Enabled          bool             `json:"enabled"`
	MaxBandwidthKBPS int              `json:"max_bandwidth_kbps"`
	Operator         string           `json:"operator,omitempty"`
	Fast             *FastRelayConfig `json:"fast,omitempty"`
}

// FastRelayConfig pins the Privacy Pass issuer (RFC 9578, token type 2,
// blind RSA) whose tokens a fast relay redeems. IssuerKey is the issuer's
// public key in base64, encoded as the RFC's Issuer Public Key; IssuerName
// names it in the token challenge, which has no redemption context and no
// origin, so a client fetches tokens before it knows its route. A route that
// spends a token here gets PassKBPS KiB/s (zero means the default) of its
// own, within the owner's MaxBandwidthKBPS for all onion traffic. SpentPath keeps spent tokens across
// restarts; empty keeps them in memory only.
//
// Certificate, base64, is the fast relay authority's word that this node
// redeems the issuer's tokens (see Config.OnionFastAuthority). The relay
// advertises it; clients treat a relay without a valid one as plain.
type FastRelayConfig struct {
	IssuerKey   string `json:"issuer_key"`
	IssuerName  string `json:"issuer_name"`
	PassKBPS    int    `json:"pass_kbps,omitempty"`
	SpentPath   string `json:"spent_path,omitempty"`
	Certificate string `json:"certificate,omitempty"`
}

// defaultOnionRelayKBPS is the forwarding budget of a relay whose owner
// opted in without naming one: about four audio calls or one video call.
const defaultOnionRelayKBPS = 256

// VeilConfig controls the Veil "Reality" DPI-resistant transport bearer.
// It is disabled by default. When enabled, the client↔relay leg is
// tunnelled inside a uTLS Chrome-fingerprint TLS stream aimed at a cover
// domain, so active DPI (e.g. Russia's TSPU) cannot distinguish it from
// ordinary HTTPS and cannot reset Moss's high-entropy Noise handshake.
//
// A relay runs Role="listener" and binds ListenAddr; clients run
// Role="dialer" (the default) and reach the relay through their normal
// connect path. The auth secret is derived from the relay's static Noise
// key (already gossiped in peer announcements) via DeriveAuthSecret, so
// no secret needs to be shared out of band — a client that holds a
// relay's descriptor can authenticate to its Veil listener.
//
// CoverSNI must be identical on both sides and SHOULD be a real domain
// the relay can reach, so unauthenticated probes spliced to it see a
// genuine certificate and page.
type VeilConfig struct {
	Enabled    bool   `json:"enabled"`
	Role       string `json:"role"`
	ListenAddr string `json:"listen_addr"`
	CoverSNI   string `json:"cover_sni"`
	TargetAddr string `json:"target_addr"`
	// Relays lists Veil-fronted relays this node dials at startup and keeps
	// a session to, regardless of Role. It is how a client behind DPI joins
	// the mesh when its ordinary UDP/TCP paths are throttled: it holds each
	// relay's veil endpoint (address + cover SNI) and static Noise key out
	// of band (shipped in the client config), so it can authenticate to the
	// listener and ride the mesh inside the TLS-masked tunnel.
	Relays []VeilRelay `json:"relays"`
}

// VeilRelay is a known Veil-fronted relay a dialer bootstraps through. Addr
// is the relay's Veil listener (host:port); CoverSNI must match the relay's
// TargetSNI; PubKeyHex is the relay's 32-byte static Noise public key (hex),
// from which the auth secret is derived — the same key the relay would
// otherwise gossip in its descriptor, pinned here so no secret is shared out
// of band.
type VeilRelay struct {
	Addr      string `json:"addr"`
	CoverSNI  string `json:"cover_sni"`
	PubKeyHex string `json:"pubkey"`
}

// IsListener reports whether this node should run the Veil Reality
// listener (relay/gateway/supernode role).
func (v VeilConfig) IsListener() bool { return v.Enabled && v.Role == "listener" }

// IsDialer reports whether this node should bootstrap through one or more
// Veil-fronted relays. It is independent of Role: any node may hold veil
// relay descriptors to survive DPI, including a listener bridging to another.
func (v VeilConfig) IsDialer() bool { return v.Enabled && len(v.Relays) > 0 }

// MasqConfig opts the node's direct peer-to-peer TCP legs into uTLS
// masquerading: dials present a Chrome ClientHello aimed at CoverSNI and
// listeners answer with a self-signed certificate, so the Noise session
// rides inside an ordinary-looking TLS stream. Both sides must set the
// same CoverSNI. This is the p2p story Veil cannot serve — no relay, no
// Reality splice, no third party needed. Enabled by default; disable with
// {"masq":{"enabled":false}} for the bare Noise path.
type MasqConfig struct {
	Enabled  bool   `json:"enabled"`
	CoverSNI string `json:"cover_sni"`
}

// IsMasq reports whether direct peer connections should be carried inside
// the uTLS Chrome-shaped TLS masquerade. CoverSNI is required: without a
// cover domain there is nothing to shape the ClientHello against.
func (m MasqConfig) IsMasq() bool { return m.Enabled && m.CoverSNI != "" }

// TelemetryConfig controls the privacy-preserving network observability layer.
// It is disabled by default. When enabled, the node contributes DP-noised,
// per-epoch aggregate metrics under an unlinkable ephemeral id and gossips a
// self-verifying, hash-chained snapshot of the network (see internal/stat).
// Nothing here exposes a node's address or stable identity.
type TelemetryConfig struct {
	Enabled      bool    `json:"enabled"`
	EpochSec     int     `json:"epoch_sec"`
	DPEpsilon    float64 `json:"dp_epsilon"`
	BandwidthCap uint64  `json:"bandwidth_cap_bytes"`
	DegreeCap    int     `json:"degree_cap"`
	KAnon        int     `json:"k_anon"`
}

func (c TelemetryConfig) epochSec() int {
	if c.EpochSec <= 0 {
		return 300
	}
	return c.EpochSec
}

// TransportConfig tunes per-session inbound buffer sizes. Increase these
// for high-throughput application traffic where bursts can exceed the
// default 256-packet queue and would otherwise be silently dropped.
//
// Setting HighThroughput=true is a convenient preset (65536 per stream
// and per UDP session) suitable for tunneling bulk traffic such as
// Minecraft chunk loading or media streams. Default values stay at 256
// to keep memory footprint small for casual chat/discovery workloads.
type TransportConfig struct {
	HighThroughput   bool `json:"high_throughput"`
	StreamBufferSize int  `json:"stream_buffer_size"`
	UDPBufferSize    int  `json:"udp_buffer_size"`
}

type GossipSubConfig struct {
	D           int `json:"D"`
	DLo         int `json:"D_lo"`
	DHigh       int `json:"D_high"`
	DOut        int `json:"D_out"`
	DLazy       int `json:"D_lazy"`
	HeartbeatMS int `json:"heartbeat_ms"`
}

type NATConfig struct {
	UPnPEnabled           bool `json:"upnp_enabled"`
	NATPMPEnabled         bool `json:"natpmp_enabled"`
	PCPEnabled            bool `json:"pcp_enabled"`
	SuperNodeMinUptimeSec int  `json:"supernode_min_uptime_sec"`
	RelayMaxBandwidthKBPS int  `json:"relay_max_bandwidth_kbps"`
	// RelaySustainedKiBPS is the bytes-per-second floor a relay bills per
	// consumer before the burst ceiling in RelayMaxBandwidthKBPS caps it.
	// Zero (the default) keeps the legacy derivation — sustained =
	// ceiling/4, i.e. 64 KiB/s at the default 256 KiB ceiling. A volunteer
	// with real uplink can raise it to the specification's 256 (KiB/s)
	// without touching the per-second burst.
	RelaySustainedKiBPS int `json:"relay_sustained_kibps"`
	// RelayConsumerCapBytes is a rolling-window byte budget per consumer
	// (relay session) per minute. Zero (the default) disables the cap — the
	// bucket in RelayMaxBandwidthKBPS still throttles instantaneous rate.
	// Set it to protect a volunteer's monthly quota from one eager
	// consumer; a session that crosses the cap is torn down with an
	// explicit RelayClose and counted, not silently starved.
	RelayConsumerCapBytes int64 `json:"relay_consumer_cap_bytes"`
	RelayMaxSessions      int   `json:"relay_max_sessions"`
	RelaySessionTTLSec    int   `json:"relay_session_ttl_sec"`
	HolePunchAttempts     int   `json:"hole_punch_attempts"`
	PortPredictionEnabled bool  `json:"port_prediction_enabled"`
	// AssumePublicReachable makes the node treat itself as publicly reachable
	// at its listen address without the inbound probe: an overlay core and a
	// relay candidate. For operators whose address is known to be public, and
	// for loopback test networks; a node behind NAT that sets it advertises
	// a core nobody can reach.
	AssumePublicReachable bool `json:"assume_public_reachable"`
}

type SecurityConfig struct {
	HandshakeTimeoutSec int `json:"handshake_timeout_sec"`
	MaxMessageSizeBytes int `json:"max_message_size_bytes"`
	RateLimitBurst      int `json:"rate_limit_burst"`
	RateLimitSustained  int `json:"rate_limit_sustained"`
	// PSKHandshake lifts the room/network PSK from a room-content key into
	// a transport handshake gate (Noise PSK, see transport.HandshakeConfig).
	// Opt-in and deliberately NOT defaulted: the substrate handshake is bound
	// to the shared networkID so nodes of different rooms discover and relay
	// for each other, and gating it on a room PSK would cut every node out
	// of that shared substrate. Nodes that opt in must agree on the PSK (and
	// the knob); a mismatch fails the handshake at the first message.
	PSKHandshake bool `json:"psk_handshake"`
}

func DefaultConfig() Config {
	return Config{
		NetworkID:           DefaultNetworkID,
		Trackers:            append([]string(nil), defaultTrackers...),
		AnnounceIntervalSec: 120,
		AnnounceJitterSec:   12,
		ListenPort:          0,
		MaxPeers:            200,
		BootstrapTimeoutSec: 3,
		LANDiscoveryEnabled: true,
		LANDiscoveryPort:    44445,
		LANDiscoveryMS:      1500,
		GossipSub: GossipSubConfig{
			D:           6,
			DLo:         4,
			DHigh:       12,
			DOut:        2,
			DLazy:       6,
			HeartbeatMS: 1000,
		},
		NAT: NATConfig{
			SuperNodeMinUptimeSec: 300,
			RelayMaxBandwidthKBPS: 256,
			RelayMaxSessions:      50,
			RelaySessionTTLSec:    1800,
			HolePunchAttempts:     3,
			PortPredictionEnabled: true,
		},
		Security: SecurityConfig{
			HandshakeTimeoutSec: 5,
			MaxMessageSizeBytes: 64 * 1024,
			RateLimitBurst:      256000,
			RateLimitSustained:  64000,
		},
		// Telemetry (the DP-noised, k-anonymous network observability layer) is
		// off by default, matching its docs (docs/API.md) and TelemetryConfig's
		// own doc comment: a plain node joins no telemetry gossip. It exposes no
		// address or stable identity, and the stat-delta path is bounded-fanout
		// gossip — but at fleet scale even bounded background traffic is traffic
		// nobody asked for, so opt in with telemetry_enabled=true.
		Telemetry: TelemetryConfig{},
		// Masq is the one transport default that is opt-OUT: a plain TCP ear
		// is a beacon that DPI can fingerprint and reset, so every node masks
		// its direct peer legs inside a Chrome-shaped uTLS stream unless it
		// explicitly asks for the bare Noise path ({"masq":{"enabled":false}}).
		// en.wikipedia.org is the shared cover: a plausible, globally
		// reachable, high-volume HTTPS domain both sides can name without
		// coordinating, and matching SNIs are what makes the ruse coherent.
		MasqConfig:      MasqConfig{Enabled: true, CoverSNI: "en.wikipedia.org"},
		ObfsPadMax:      256,
		DHTEnabled:      true,
		DHTPort:         0,
		PeerCacheMax:    256,
		PeerCacheTTLSec: 7 * 24 * 60 * 60,
	}
}

// DefaultOfflineConfig returns a preset that talks to nobody outside the
// local network: no trackers, no DHT, no Veil relays — discovery is static
// peers plus LAN multicast only. It is the isolated-network story (a site, a
// disaster box, an air-gapped lab): the public bootstrap servers must never
// see an infohash from a deployment that decided not to exist publicly.
// Everything else — encryption, gossip, NAT traversal among the nodes that
// are there — is unchanged.
func DefaultOfflineConfig() Config {
	c := DefaultConfig()
	c.Trackers = nil
	c.DHTEnabled = false
	c.Veil.Enabled = false
	// Masq stays off here on purpose, unlike DefaultConfig. An isolated
	// deployment has no DPI threat to hide from — everything stays on the
	// loopback/LAN — so the masquerade buys nothing while its TLS layer
	// adds handshake latency, per-listener certificate generation, and
	// debug friction to exactly the traffic (local static peers) that is
	// easiest to inspect. The preset is deliberately explicit about this
	// rather than inheriting the new opt-out default, so an air-gapped stand
	// never silently re-encrypts what was never going to leave the host.
	c.MasqConfig = MasqConfig{}
	return c
}

// IsOffline reports whether a config keeps the node off the public bootstrap:
// no trackers and no DHT. Static peers and LAN discovery still work — that is
// the point of an offline preset — but a node with no static peers and no LAN
// can only be joined by someone who already knows its address.
func (c *Config) IsOffline() bool {
	return len(c.Trackers) == 0 && !c.DHTEnabled
}

// Config accessors take a POINTER receiver on purpose.
//
// A value receiver copies the whole struct on every call, which means every
// accessor reads every field — including ones it has no interest in. The race
// detector is right to call that a read: n.config.AnnounceInterval() was landing
// on MaxPeers and racing anything that touched it, an entanglement between
// unrelated settings that no caller asked for and none could see.
func (c *Config) obfsPadMax() int {
	if c.ObfsPadMax <= 0 {
		return 256
	}
	return c.ObfsPadMax
}

func (c *Config) maxPeersPerSubnet() int {
	if c.MaxPeersPerSubnet <= 0 {
		return 2
	}
	return c.MaxPeersPerSubnet
}

func (c *Config) peerCacheMax() int {
	if c.PeerCacheMax <= 0 {
		return 256
	}
	return c.PeerCacheMax
}

func (c *Config) peerCacheTTL() time.Duration {
	if c.PeerCacheTTLSec <= 0 {
		return 7 * 24 * time.Hour
	}
	return time.Duration(c.PeerCacheTTLSec) * time.Second
}

func ParseConfig(raw string) (Config, error) {
	cfg := DefaultConfig()
	if raw == "" {
		return cfg, nil
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return Config{}, err
	}
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return Config{}, err
	}
	cfg.applyDefaults(fields)
	return cfg, nil
}

func (c *Config) applyDefaults(fields map[string]json.RawMessage) {
	d := DefaultConfig()
	if c.NetworkID == "" {
		c.NetworkID = d.NetworkID
	}
	if _, ok := fields["trackers"]; !ok && len(c.Trackers) == 0 {
		c.Trackers = d.Trackers
	}
	if c.AnnounceIntervalSec <= 0 {
		c.AnnounceIntervalSec = d.AnnounceIntervalSec
	}
	if c.AnnounceJitterSec <= 0 {
		c.AnnounceJitterSec = d.AnnounceJitterSec
	}
	if c.MaxPeers <= 0 {
		c.MaxPeers = d.MaxPeers
	}
	if c.BootstrapTimeoutSec <= 0 {
		c.BootstrapTimeoutSec = d.BootstrapTimeoutSec
	}
	if c.LANDiscoveryPort <= 0 {
		c.LANDiscoveryPort = d.LANDiscoveryPort
	}
	if c.LANDiscoveryMS <= 0 {
		c.LANDiscoveryMS = d.LANDiscoveryMS
	}
	if c.GossipSub.D <= 0 {
		c.GossipSub.D = d.GossipSub.D
	}
	if c.GossipSub.DLo <= 0 {
		c.GossipSub.DLo = d.GossipSub.DLo
	}
	if c.GossipSub.DHigh <= 0 {
		c.GossipSub.DHigh = d.GossipSub.DHigh
	}
	if c.GossipSub.DOut <= 0 {
		c.GossipSub.DOut = d.GossipSub.DOut
	}
	if c.GossipSub.DLazy <= 0 {
		c.GossipSub.DLazy = d.GossipSub.DLazy
	}
	if c.GossipSub.HeartbeatMS <= 0 {
		c.GossipSub.HeartbeatMS = d.GossipSub.HeartbeatMS
	}
	if c.NAT.SuperNodeMinUptimeSec <= 0 {
		c.NAT.SuperNodeMinUptimeSec = d.NAT.SuperNodeMinUptimeSec
	}
	if c.NAT.RelayMaxBandwidthKBPS <= 0 {
		c.NAT.RelayMaxBandwidthKBPS = d.NAT.RelayMaxBandwidthKBPS
	}
	if c.NAT.RelayMaxSessions <= 0 {
		c.NAT.RelayMaxSessions = d.NAT.RelayMaxSessions
	}
	if c.NAT.RelaySessionTTLSec <= 0 {
		c.NAT.RelaySessionTTLSec = d.NAT.RelaySessionTTLSec
	}
	if c.NAT.HolePunchAttempts <= 0 {
		c.NAT.HolePunchAttempts = d.NAT.HolePunchAttempts
	}
	if c.Security.HandshakeTimeoutSec <= 0 {
		c.Security.HandshakeTimeoutSec = d.Security.HandshakeTimeoutSec
	}
	if c.Security.MaxMessageSizeBytes <= 0 {
		c.Security.MaxMessageSizeBytes = d.Security.MaxMessageSizeBytes
	}
	if c.Security.RateLimitBurst <= 0 {
		c.Security.RateLimitBurst = d.Security.RateLimitBurst
	}
	if c.Security.RateLimitSustained <= 0 {
		c.Security.RateLimitSustained = d.Security.RateLimitSustained
	}
}

func (c *Config) Heartbeat() time.Duration {
	return time.Duration(c.GossipSub.HeartbeatMS) * time.Millisecond
}

func (c *Config) HandshakeTimeout() time.Duration {
	return time.Duration(c.Security.HandshakeTimeoutSec) * time.Second
}

func (c *Config) AnnounceInterval() time.Duration {
	return time.Duration(c.AnnounceIntervalSec) * time.Second
}

// AnnounceJitter is the random spread added to (and subtracted from) each
// announce interval so that a fleet of nodes does not re-announce in
// lockstep and hammer the same trackers in the same instant. Zero means the
// caller wants no jitter at all.
func (c *Config) AnnounceJitter() time.Duration {
	return time.Duration(c.AnnounceJitterSec) * time.Second
}

// Game stream IDs reserved by the game preset. The transport reserves 0
// (raw) and DefaultStream (gossip); the agreed allocation hands 100/101 to
// the game profile, 200+ to the TUN intranet and 300+ to the messenger.
// The constants live next to the profile so the reserved ranges are visible
// wherever the preset is configured.
const (
	// GameStateStreamID carries entity state ticks: the latest sample
	// wins, so ApplyGameProfile marks this stream latest-wins.
	GameStateStreamID transport.StreamID = 100
	// GameInputStreamID carries player input: every sample matters, so it
	// keeps the reliable default stream policy.
	GameInputStreamID transport.StreamID = 101
)

// GameProfile presets a node for real-time game traffic. It is standalone
// configuration — the transport applies it through ApplyGameProfile, and
// the applied InterestRadius and AreaChannelPrefix are stored as the
// node's area-of-interest settings for directed snapshot sends; re-apply
// after building a new profile. V2 keeps the transport honest about its
// role: delta compression of snapshots (SendSnapshotDelta/
// DecodeSnapshotDelta) and interest-radius culling are transport services,
// while client-side prediction stays an application concern exposed
// through the Predictor hook (SetGamePredictor), and authority
// arbitration lives above the mesh layer.
type GameProfile struct {
	// TickRateHz is the application's simulation rate in hertz. The
	// transport does not tick; this documents the cadence the state
	// stream is fed at and is validated, nothing more.
	TickRateHz int `json:"tick_rate_hz"`
	// StateStreamID is the stream entity state is published on. It must
	// be non-zero, not the default stream, and distinct from
	// InputStreamID; ApplyGameProfile marks it latest-wins.
	StateStreamID transport.StreamID `json:"state_stream_id"`
	// InputStreamID is the stream player input is sent on. It must be
	// non-zero, not the default stream, and distinct from StateStreamID;
	// it keeps the reliable default policy — losing an input sample is
	// worse than delaying it.
	InputStreamID transport.StreamID `json:"input_stream_id"`
	// SnapshotMaxBytes is the application's budget for one snapshot
	// message sent over the directed path (SendSnapshot). 0 means the
	// transport-wide Security.MaxMessageSizeBytes applies unchanged; a
	// positive value must at least fit the fixed snapshot header
	// (SnapshotWireSize). The transport always enforces
	// MaxMessageSizeBytes; this field bounds the extension space after
	// the fixed header.
	SnapshotMaxBytes int `json:"snapshot_max_bytes"`
	// InterestRadius is the area-of-interest radius in world units. 0
	// means no AOI filtering: every subscriber sees every state update. A
	// positive radius is enforced by the directed snapshot sends —
	// SendSnapshot and SendSnapshotDelta silently drop (and count) sends
	// to targets whose last known position lies outside the radius. See
	// AreaChannelPrefix for the pub/sub channel half of AOI.
	InterestRadius float64 `json:"interest_radius"`
	// AreaChannelPrefix is prepended to an area ID to form the pub/sub
	// channel AOI members subscribe to: "<prefix><areaID>". Empty is only
	// valid when InterestRadius is 0 (no AOI means no area channels).
	AreaChannelPrefix string `json:"area_channel_prefix"`
}

// DefaultGameProfile returns the standard game preset: 20 Hz ticks, entity
// state on stream 100 (latest-wins), player input on 101 (reliable),
// snapshot messages bounded by 2 KiB — headroom for the fixed 37-byte
// header plus extension bytes — and area channels named "room:area:<id>".
func DefaultGameProfile() GameProfile {
	return GameProfile{
		TickRateHz:        20,
		StateStreamID:     GameStateStreamID,
		InputStreamID:     GameInputStreamID,
		SnapshotMaxBytes:  2048,
		InterestRadius:    0,
		AreaChannelPrefix: "room:area:",
	}
}
