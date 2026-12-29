# Socket.IO Admin UI

This document owns the contract between the v2 server and the official
[Socket.IO Admin UI](https://github.com/socketio/socket.io-admin-ui): the wire events, the
supported features, authentication, redaction, buffering, synchronization and the Go
declarations of roadmap stage 5L-B. It covers one server with the memory adapter; the
cluster contract is added by stage 5C ([ROADMAP.md](ROADMAP.md), Stage 5).

**Status:** nothing described here is implemented. The declarations in
[Root package](#root-package-additions) and [Module contrib/admin](#module-contribadmin)
are contract text of 5L-B; no Go file declares them.

## Pinned upstream

| Component | Version |
| --- | --- |
| UI and instrumentation | [`@socket.io/admin-ui@0.5.1`](https://www.npmjs.com/package/@socket.io/admin-ui/v/0.5.1), tag `0.5.1`, commit `232d87af04777b108725bd70c248b5e929a5057d` |
| UI build | `ui/dist` of that package (`js/app.0d7d7845.js`), the build https://admin.socket.io serves |
| Client inside the UI | `socket.io-client` 4.5.0, `socket.io-msgpack-parser` 3.0.1 |
| Reference server of the fixtures | `socket.io` 4.8.4 with `socket.io-client` 4.8.4 |

[`v2/contrib/admin/testdata`](../v2/contrib/admin/testdata/README.md) holds the packets an
admin client exchanges with that instrumentation, and the program that records them. The
fixtures are the reference for every message below; this document wins where
[Differences](#differences-from-the-pinned-instrumentation) lists one.

## Wire contract

The admin client is an ordinary Socket.IO client of the admin namespace (default `/admin`).
All events are positional. A *time* is a string in the form of JavaScript's
`Date.prototype.toJSON`: UTC with milliseconds, `2026-01-01T00:00:01.000Z`. A *timestamp* is
a number, Unix milliseconds.

### Server to UI

| Event | Arguments | Mode | Effect in the UI |
| --- | --- | --- | --- |
| `session` | `sessionId` string | both | stored in the browser and sent as `auth.sessionId` after a page load |
| `config` | `{supportedFeatures: string[]}` | both | selects pages and buttons |
| `server_stats` | `ServerStats` | both | server list, dashboard; a server without one for 10 s is shown as unhealthy |
| `all_sockets` | `Socket[]` | development | **replaces** every socket, room and client |
| `socket_connected` | `Socket`, time | development | adds the socket; ignored for a known ID, except in the event list |
| `socket_updated` | `{id, nsp, data}` or `{id, nsp, transport}` | development | deep-merged into a known socket: a removed object key stays visible |
| `socket_disconnected` | `nsp`, `id`, `reason` strings, time | development | removes the socket |
| `room_joined` | `nsp`, `room`, `id` strings, time | development | adds the socket to the room **without a duplicate check** |
| `room_left` | `nsp`, `room`, `id` strings, time | development | removes the socket from the room and an empty room |
| `event_received` | `nsp`, `id` strings, `args` array, time | development | event list |
| `event_sent` | `nsp`, `id` strings, `args` array, time | development | event list |

`args` starts with the event name; an acknowledgement callback is not listed. Binary values
are attachments of the admin event with the standard placeholders, numbered from 0, so the
admin event is a BINARY_EVENT. An outgoing event is reported once per recipient.

`Socket`:

| Field | Type | Value |
| --- | --- | --- |
| `id`, `nsp` | string | socket ID and namespace |
| `clientId` | string | opaque key of the Engine.IO session; equal for the sockets of one session |
| `transport` | string | `polling` or `websocket`, the current one |
| `data` | any JSON | `RemoteSocket.Data`, `{}` when there is none |
| `handshake` | object | `address`, `headers`, `query`, `issued` (timestamp), `secure`, `time`, `url`, `xdomain` of `RemoteSocket.Handshake` (ROADMAP 2.3, *Accessors*), never `auth` |
| `rooms` | string[] | includes the room of the socket ID; the order has no meaning |

`handshake.address` is the header `cf-connecting-ip`, else `x-forwarded-for`, else the peer
address. A client can forge both headers: the value is for display.

`ServerStats`:

| Field | Type | Value |
| --- | --- | --- |
| `serverId` | string | key of the server in the UI |
| `hostname`, `pid` | string, number | of the process |
| `uptime` | number | seconds, fractional |
| `clientsCount`, `pollingClientsCount` | number | open Engine.IO sessions, and those on polling |
| `namespaces` | `{name: string, socketsCount: number}[]` | every registered namespace |
| `aggregatedEvents` | `{timestamp, type, subType?, count}[]` | counts since the previous `server_stats`, one entry per second, type and subtype |

The aggregated types are `rawConnection`, `rawDisconnection` (with the Engine.IO close reason
as `subType`), `packetsIn`, `packetsOut`, `bytesIn` and `bytesOut`. Packets and bytes count
Engine.IO MESSAGE packets with a non-empty payload; bytes exclude the packet type and base64.
`subType` is absent for the other types.

### Order

- After the CONNECT packet: `session` when the client logged in with credentials, `config`,
  and in development mode `all_sockets`.
- A connecting socket: `room_joined` for each room it is in, then `socket_connected`, whose
  `rooms` lists them. The UI ignores the rooms of a socket it does not know.
- An ending socket: `socket_disconnected`, then `room_left` for each of its rooms.
- `server_stats` every two seconds while an admin client is connected.

### UI to server

| Event | Arguments | Go operation |
| --- | --- | --- |
| `join` | `nsp`, `room`, `filter?` | `SocketsJoin` |
| `leave` | `nsp`, `room`, `filter?` | `SocketsLeave` |
| `_disconnect` | `nsp`, `close` boolean, `filter?` | `DisconnectSockets` |
| `emit` | `nsp`, `filter` or `null`, event name, `...args` with attachments | `BroadcastOperator.SendPacket` |

`filter` is one room name; the UI passes a socket ID to select one socket. An absent, `null`
or empty filter selects the namespace. `close` false ends the namespace socket, true closes
its Engine.IO session. The pinned UI sends `join`, `leave` and `_disconnect`, never `emit`,
and requests no acknowledgement; the result of a command is visible through live updates.

### Supported features

The order is that of the pinned instrumentation.

| `AllowCommands` | Adapter | Production | Development |
| --- | --- | --- | --- |
| false (default) | any | `AGGREGATED_EVENTS` | `AGGREGATED_EVENTS`, `ALL_EVENTS` |
| true | with `SocketCommander`, as the memory adapter | `EMIT`, `JOIN`, `LEAVE`, `DISCONNECT`, `MJOIN`, `MLEAVE`, `MDISCONNECT`, `AGGREGATED_EVENTS` | the same, then `ALL_EVENTS` |
| true | without it | `EMIT`, `AGGREGATED_EVENTS` | `EMIT`, `AGGREGATED_EVENTS`, `ALL_EVENTS` |

`JOIN`, `LEAVE` and `DISCONNECT` need the capability too, because the UI selects one socket
by a room filter, the same operation as the bulk forms.

### Differences from the pinned instrumentation

| Upstream | Go | Reason |
| --- | --- | --- |
| `session` precedes the CONNECT packet | every event follows it | the client in the pinned UI drops events that arrive before its `connect` handler registers listeners, so `session` is lost and a page load asks for credentials |
| an admin client sees its own `room_joined` and `socket_connected` before `config` | its own socket is in `all_sockets`, or follows as `socket_connected` | the snapshot may precede its CONNECT packet |
| development mode and commands are the defaults | production mode, read-only | detailed data and commands are opt-in |
| all headers are sent | see [Redaction](#redaction) | credentials |
| `clientId` is a prefix of the Engine.IO session ID | 12 characters of a hash of it | the ID authorizes polling requests |
| `socket_updated` may precede `socket_connected` for data set in a middleware | not sent; `socket_connected` carries the data | the UI ignores it |
| changing a member of `socket.data` is observed | `SetData` is; mutating the stored value is not | Go values have no change notification |
| a command to an unknown namespace creates it | ignored and logged | a client must not create namespaces |
| `emit` to the admin namespace is delivered | ignored and logged | it would forge `config` or `session` for other admins |
| `aggregatedEvents` start at instrumentation | they start with the first admin client | nobody reads the earlier ones |
| the default `serverId` is the hostname | hostname, `#`, process ID | two servers on a host stay distinct |

A fixture test replays the steps against a Go server and compares the decoded packets step
by step. Object member order, the order of `rooms`, IDs, `clientId`, addresses, transport
headers and the byte counts are not compared; `time` compares by its parsed instant.

## Modes

Production mode sends `config` and `server_stats` only; it registers no observer. Development
mode adds the per-socket events. It exposes handshakes, socket data and event arguments of
every client to each admin, and its cost grows with the event rate.

The admin namespace is part of what the UI shows: admin sockets appear in `all_sockets`, in
the connection and room events and in `namespaces`, and the Engine.IO counters include their
traffic, as upstream. Events of the admin namespace are never reported: the observer
callback discards them before any queue, so reporting an event produces no further event.
One server has one instrumentation; a second `Start` for it fails, because two would report
each other's events without end.

## Authentication

- Exactly one of `Authenticate` and `DisableAuth` is set; otherwise `Instrument` returns an
  error. `Start` logs `DisableAuth` at WARN: with it, everyone who can reach the server, and
  every web page of an origin that its transports accept, can use the admin namespace.
- The CONNECT payload is `{username, password}` or `{sessionId}`. A member that is not a
  string, or a missing one, counts as absent. Nothing in it can end the process or skip the
  check.
- `BasicAuth` compares SHA-256 digests of the username in constant time and always runs
  bcrypt on the password, for an unknown username too, so that timing does not reveal the
  username. It accepts the `$2a$`, `$2b$` and `$2y$` prefixes and rejects a malformed hash
  at construction. At most four checks run at once per server; the others wait within
  `ConnectTimeout`, so logins cannot take every CPU.
- Every failure is the CONNECT_ERROR message `invalid credentials`, the text that makes the
  UI open its login dialog. A store or `Authenticate` error is a failure too, logged at WARN
  without the credentials.
- A login with credentials creates a session: 16 bytes of `crypto/rand` in hex, saved with
  `SessionTTL` (default 24 h) and sent as `session`. The lifetime is fixed at login and is
  not extended by use. If the save fails, the login succeeds without `session`. A session
  login sends no `session`, as upstream. The UI sends the session ID after a page load and
  repeats the credentials on a reconnection, which creates another session.
- Credentials and session IDs are never logged, never stored in `SetData` and never sent to
  another admin client.

`AllowCommands` false is enforced in the command handler, not only by `config`: a command is
rejected before its arguments are decoded. Accepted commands are logged at INFO with the
socket ID of the admin, the command, the namespace, the filter and the number of sockets.

## Redaction

The handshake never contains `auth`, and its headers never contain `authorization`, `cookie`
and `proxy-authorization` (`socketio.RedactHandshake`). On top of that:

- `RedactNames` lists header and query parameter names, compared without case, whose values
  are replaced by `[redacted]`, in `headers`, `query` and the query string of `url`. The
  default is `DefaultRedactNames()`: `set-cookie`, `x-api-key`, `x-auth-token`,
  `x-csrf-token`, `sec-websocket-key`, `access_token`, `api_key`, `apikey`, `auth`, `jwt`,
  `password`, `secret`, `session`, `token`.
- `RedactData` and `RedactArguments` receive the socket data and the event arguments and
  return what is sent. They are nil by default: development mode sends both as they are.
- `handshake.address` is computed after redaction.

Redaction runs on the worker of the admin client, before a record is written.

## Buffering and overflow

The observer callback copies a record into the queue of each admin client and returns. It
sends nothing, runs no application code and does not wait for a client. One worker per admin
client encodes, redacts and sends.

- The queue is bounded by `QueueRecords` (default 8192) and `QueueBytes` (default 8 MiB),
  initial synchronization included. An event counts its arguments and attachments, every
  record 256 bytes more.
- The worker sends at most half of the outbound budgets of the session, then waits in
  `Socket.Flush`, so that a burst fills the admin queue and not the outbound queue.
- On overflow the queue is discarded, the number of dropped records is logged at WARN and
  the connection is ended with `Socket.Abort`. A partial view is never continued. The UI
  reconnects by itself and gets a fresh `all_sockets`; after a DISCONNECT packet it would
  not, because `socket.io-client` does not reconnect after one.
- Event arguments above `MaxPayloadBytes` (default 64 KiB, at most half of `MaxEventBytes`)
  are not copied; `args` is then `[name, "[omitted: N bytes]"]`. The same form replaces
  arguments that the codec cannot nest in the admin event.
- `all_sockets` is one message and cannot exceed `MaxEventBytes` (default 1 MiB). It carries
  the sockets that fit; the others follow as `socket_connected` with their connection time.
  A socket whose record exceeds half of `MaxEventBytes` is sent with empty `headers` and
  `data`.

## Snapshot and live updates

`Server.Snapshot` returns the connected sockets with a *watermark*, and every observed state
change carries a greater one than the change before it. For one admin client in development
mode the worker:

1. attaches the queue of the client, which starts to collect every observation;
2. registers the server's observer, when this is the first such client;
3. takes the snapshot, with watermark W;
4. sends `session`, `config` and `all_sockets`;
5. sends the collected records in order without the state changes at or below W, and then
   the live ones.

Attaching before the snapshot makes a missed change impossible; dropping at or below W makes
a repeated one impossible. A repeated `room_joined` would show a socket twice, and a repeated
`socket_connected` would resurrect one that has ended. Event reports and transport upgrades
carry no watermark and are always sent: the first only extend the event list, and an upgrade
is idempotent. Records of one socket are queued in watermark order; those of different
sockets may not be, so the worker compares each record.

The **synchronization boundary** is one read-write lock of the server. Every change of
observed state holds it for reading, from the change to the return of the observer callbacks;
`Snapshot` and the registration of an observer hold it for writing. The rules for the root:

- Observed state is the set of namespaces, the set and state of sockets, room membership and
  `SetData`. Each change happens under the boundary and, for one socket, also under its own
  lock, so the changes of a socket are ordered. Emitting and dispatching do not take the
  boundary.
- The order is socket lock, boundary, adapter lock. `Snapshot` takes no socket lock and no
  namespace or server lock: under the write lock no writer of that state runs.
- Ending a socket marks it closed, reports the disconnection, removes the membership and
  reports the rooms inside one read section.
- `room_joined` and `room_left` report actual changes. `Adapter` does not return them, so the
  root compares with `SocketRooms`, and only while an observer is registered.
- A socket is in a snapshot, and its connection is reported, once its CONNECT packet is
  queued. Room changes are reported from the moment it enters its first room.
- No application code runs under the boundary: `Data` is encoded after it is released and
  may be newer than W, which the following `ObserveDataUpdated` repeats.

A snapshot delays connects, disconnects, room changes and `SetData` for the time to copy the
membership; it does not delay events, acknowledgements or heartbeats.

## Lifecycle

`Instrument` is called before `NewServer` and adds hooks; `Start` creates the admin
namespace. Goroutines and the ticker exist only while an admin client is connected, and the
observer is registered only while one is connected in development mode. Without one, the
hooks keep the number of polling sessions and the transport of each session, and nothing else.

`Server.Shutdown` and `Server.Close` end the admin clients like all others, and the UI
reconnects to the restarted server. `Admin.Close` stops the instrumentation of a running
server: it aborts the admin connections, waits for the workers, releases the observer and
rejects later connections; it is idempotent. After either, no goroutine of the module
remains. The module logs through `Namespace.Logger()`.

## Connecting the UI

The server URL in the UI has no namespace; the namespace, the path (default `/socket.io`)
and WebSocket-only are advanced options. The UI requests with credentials, polling first.

- By default both transports serve browsers of the same origin only. A UI on another origin,
  the hosted one included, needs `polling.Transport.CheckOrigin` to accept that origin, which
  adds `Access-Control-Allow-Origin` with the origin and `Access-Control-Allow-Credentials`,
  and `websocket.Transport.CheckOrigin` too. Without the first the UI cannot connect, unless
  the WebSocket-only option is set; without the second it stays on polling. Accept the exact
  origin, for example `https://admin.socket.io`, not every origin.
- With `DisableCORS` the proxy or middleware that adds the CORS headers has to send both.
- The hosted UI is an HTTPS page, so the browser requires HTTPS of the server, except on
  `localhost`.

## Root package additions

Contract of 5L-B, not declared yet. All are additive to the frozen contract
([API.md](API.md#frozen-contract)).

```go
package socketio

// Watermark is a position in the state changes of one Server. Greater is later. Watermarks
// of different Server values, or of a restarted process, do not compare.
type Watermark uint64

type ObservationKind int

const (
	ObserveNamespaceCreated ObservationKind = iota + 1
	ObserveSocketConnected
	ObserveSocketDisconnected
	ObserveRoomJoined
	ObserveRoomLeft
	ObserveDataUpdated
	ObserveEventReceived
	ObserveEventSent
)

// Observation is one change or event. Observers ignore kinds they do not know.
type Observation struct {
	Kind      ObservationKind
	Watermark Watermark  // of a state change; zero for the two event kinds
	Time      time.Time
	Info      SocketInfo // only Namespace is set for ObserveNamespaceCreated
	Socket    *Socket    // nil for ObserveNamespaceCreated
	Rooms     []Room     // of ObserveSocketConnected; owned by the observer
	Room      Room       // of ObserveRoomJoined and ObserveRoomLeft
	Reason    string     // of ObserveSocketDisconnected
	// Packet is the EVENT of the two event kinds: Data is the argument array with the event
	// name first. It is borrowed and valid only during the call.
	Packet parser.Packet
}

// Observer receives observations. Notify is called synchronously with locks of the server
// held: it must not block, run application code or call a method of a Server, Namespace or
// Socket. It is called concurrently; the calls for one socket's state are ordered.
type Observer struct {
	Notify func(Observation)
	Events bool // also ObserveEventReceived and ObserveEventSent
}

// Observe registers o until stop is called. A state change that completes after Observe
// returned is observed. After stop returned no state change is delivered; an event call
// that is running may still end. It returns an error matching ErrNamespaceClosed once
// shutdown has begun.
func (s *Server) Observe(o Observer) (stop func(), err error)

// Snapshot is the state after every change up to Watermark and none after it, except that
// Socket.Data may be newer.
type Snapshot struct {
	Watermark  Watermark
	Namespaces []NamespaceInfo
	Sockets    []SocketSnapshot
}

type SocketSnapshot struct {
	Info   SocketInfo
	Socket RemoteSocket
}

func (s *Server) Snapshot() Snapshot

// NamespaceInfo describes a registered namespace; Sockets counts its connected sockets.
type NamespaceInfo struct {
	Name    string
	Sockets int
}

func (s *Server) Namespaces() []NamespaceInfo // sorted by name

// Snapshot encodes the handshake and the current data as LocalSockets.Snapshot does. It
// works after the socket ended too, with no rooms.
func (s *Socket) Snapshot() RemoteSocket

// Flush waits until the messages queued on the session before the call have been written
// to the transport. It returns the error of ctx, or one matching ErrSocketClosed.
func (s *Socket) Flush(ctx context.Context) error

// Abort closes the Engine.IO session at the transport, without a DISCONNECT packet and
// without draining, so that a client reconnects. Otherwise it behaves as Close.
func (s *Socket) Abort() error

// SendPacket broadcasts the EVENT p, without an acknowledgement ID, to the selection.
func (b BroadcastOperator) SendPacket(ctx context.Context, p parser.Packet) (BroadcastResult, error)

// SocketCommander is an optional capability of an Adapter, found by type assertion. Empty
// Rooms select every socket of the namespace.
type SocketCommander interface {
	SocketsJoin(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	SocketsLeave(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	DisconnectSockets(ctx context.Context, opts BroadcastOptions, closeSession bool) (CommandResult, error)
}

// CommandResult counts the local sockets the command was applied to. Published records that
// the broker accepted the command, never that a peer executed it.
type CommandResult struct {
	LocalSockets int
	Published    bool
}

// Commands returns the capability of the namespace's adapter, or nil.
func (n *Namespace) Commands() SocketCommander

// LocalCommander is implemented by the value of Namespace.LocalSockets. An adapter applies
// commands through it, so that they take the path of Socket.Join, Socket.Leave,
// Socket.Disconnect and Socket.Close. A socket that is gone yields ErrSocketClosed.
type LocalCommander interface {
	Join(sid SocketID, rooms []Room) error
	Leave(sid SocketID, rooms []Room) error
	Disconnect(sid SocketID, closeSession bool) error
}
```

**Command semantics.**

- A command selects local sockets once, as a broadcast does, and applies to each. A socket
  that ended meanwhile is not counted and is no error; one that is already in the room, or
  not in it, is counted.
- Success means that every selected local socket was handled and, unless `Flags.Local` is
  set or there is no broker, that the broker accepted the command. It is not a confirmation
  by peers.
- `ctx` bounds the local loop and the publication, not remote execution. It is checked before
  each socket; when it ends, the result counts the sockets already handled and the error
  matches `ctx.Err()`.
- A partial result comes with its error; local and publication errors are joined. Nothing is
  retried or undone.
- `DisconnectSockets` returns when the sockets have ended, before their queues are drained
  and before `OnDisconnect` ran, so an admin may disconnect itself.
- The memory adapter never publishes. Built over a `LocalSockets` without `LocalCommander`, it
  returns an error matching `errors.ErrUnsupported`.

**Fire points.** `ObserveEventReceived` fires on the reader for each EVENT of an open socket,
before it is queued for the handler, handled or not. `ObserveEventSent` fires once per
recipient when the event enters the queue of the socket, also behind a pending CONNECT.
Acknowledgements and control packets are not events. Without an observer the cost is one
atomic load per event and no allocation, and one uncontended read lock per state change.

| Choice | Reason |
| --- | --- |
| one `Observation` struct and one callback | one queue keeps the order; kinds and fields are additive |
| `Observe` and `Snapshot` separate | one observer serves many admins; observing first and comparing watermarks gives the guarantee of an atomic pair |
| `Socket` in the observation, encoded later | encoding calls `MarshalJSON` of the application, which must not run under a lock |
| `Packet` borrowed | its `Data` is the wire form of `args`; the server copies nothing for observers |
| `SocketSnapshot` is plain data around `RemoteSocket` | same redaction; a 5C adapter can encode it |
| `Watermark` is a number per server | comparable and encodable; the module adds `serverId` |
| `Namespaces` beside `Snapshot` | production mode needs the counts every two seconds, not the sockets |
| `Commands` instead of methods on `BroadcastOperator` | one accessor both detects and calls the capability |
| `CommandResult` instead of `BroadcastResult` | the count means applied, not enqueued |
| `LocalCommander` | an adapter that changed its own membership would bypass the socket lock and the boundary; `LocalSockets` is frozen |
| `Flush`, `Abort` | flow control for a sender faster than its client, and an end after which the UI reconnects; `Close` sends DISCONNECT |
| `BroadcastOperator.SendPacket` | a typed event has a fixed number of arguments, `emit` any |

### Hooks reused from stage 2.4

| Need | Source |
| --- | --- |
| `rawConnection`, sessions by transport | `engineio.Hooks.SessionOpen` |
| `rawDisconnection`, sessions by transport | `engineio.Hooks.SessionClose` |
| transport of a session, `socket_updated` with `transport` | `engineio.Hooks.UpgradeEnd` without an error; the module maps the SID to the sockets it knows from observations |
| packet and byte counts | `engineio.Hooks.PacketRead` and `PacketWrite`, `PacketInfo.Bytes` of MESSAGE packets |
| `clientsCount` | `Server.Count` |

The Socket.IO hooks do not suffice. `ConnectEnd` and `Disconnect` run outside the boundary,
the second only after the running handler returned, so they cannot be ordered against a
snapshot; `EventStart` and `MessageQueued` carry no arguments; no hook reports rooms or data.

### Extension by stage 5C

The cluster stage adds, without changing a declaration above: an optional adapter interface
that carries a node's `Snapshot` and state changes, for which a watermark counts within one
node and one process lifetime; `SocketCommander` in the Redis and NATS adapters, with
`Published` set; and a `SessionStore` over Redis.

## Module contrib/admin

Contract of 5L-B, not declared yet. The module path is
`github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2`; it depends on the root module and
`golang.org/x/crypto/bcrypt`.

```go
package admin

// Instrument returns a copy of opts with the hooks of the module chained after its own, for
// NewServer. It validates cfg and starts nothing.
func Instrument(opts socketio.Options, cfg Options) (socketio.Options, *Admin, error)

type Admin struct{ /* unexported */ }

// Start creates the admin namespace of srv, which NewServer built from the options that
// Instrument returned. It fails when the namespace already has callbacks or srv is already
// instrumented. ctx bounds the creation of the namespace.
func (a *Admin) Start(ctx context.Context, srv *socketio.Server) error
func (a *Admin) Close() error

type Mode int

const (
	ModeProduction Mode = iota
	ModeDevelopment
)

// Options configures the instrumentation. Zero selects the default of a field; a negative
// number is an error.
type Options struct {
	Namespace string // "/admin"
	ServerID  string // hostname, "#" and process ID

	Authenticate AuthFunc // required unless DisableAuth is true
	DisableAuth  bool
	Sessions     SessionStore  // NewMemorySessionStore()
	SessionTTL   time.Duration // 24 h

	Mode           Mode          // ModeProduction
	AllowCommands  bool          // false: read-only
	CommandTimeout time.Duration // 5 s

	QueueRecords    int // 8192
	QueueBytes      int // 8 MiB
	MaxPayloadBytes int // 64 KiB

	RedactNames     []string // nil: DefaultRedactNames(); an empty slice redacts none
	RedactData      func(namespace string, data json.RawMessage) json.RawMessage
	RedactArguments func(namespace, event string, args parser.Arguments) parser.Arguments
}

func DefaultRedactNames() []string

// AuthFunc reports whether the credentials are valid. It must take the same time for an
// unknown username as for a wrong password. ctx ends with Options.ConnectTimeout.
type AuthFunc func(ctx context.Context, username, password string) (bool, error)

// BasicAuth accepts one username with a bcrypt hash of its password.
func BasicAuth(username string, bcryptHash []byte) (AuthFunc, error)

// SessionStore keeps login sessions. Implementations are safe for concurrent use and honour
// ctx. A session is unknown once ttl has passed since SaveSession.
type SessionStore interface {
	SaveSession(ctx context.Context, id string, ttl time.Duration) error
	SessionExists(ctx context.Context, id string) (bool, error)
}

// NewMemorySessionStore returns a store of this process. It keeps at most 10 000 sessions
// and drops those that expire first.
func NewMemorySessionStore() SessionStore
```

| Choice | Reason |
| --- | --- |
| `Instrument` before `NewServer`, `Start` after | hooks are fixed at `NewServer`, and the session counters must see every session |
| `AllowCommands` and `ModeProduction` as zero values | the zero `Options` is read-only and sends no client data |
| `AuthFunc` | other user stores without a new option |
| the store gets the TTL and the plain session ID | expiry works in Redis; 5C can share the key format of a Node store |
| no `Delete` in `SessionStore` | the UI has no logout; an optional interface can add it |
| `RedactNames` beside two functions | the common case needs no JSON editing |
| no option for proxy headers | the address is for display and matches the UI's reference |
