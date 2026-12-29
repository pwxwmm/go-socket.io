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
admin client exchanges with that instrumentation, and the program that records them. Where
a fixture and this document differ, this document applies;
[Comparison with the fixtures](#comparison-with-the-fixtures) lists every such place.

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
| `server_stats` | `ServerStats` | both | server list, dashboard; a server without one for 10 s is shown as unhealthy, stays in the list and in every total |
| `all_sockets` | `Socket[]` | development | **replaces** every socket, room and client, at any time; selects the namespace the pages show, which no other event does |
| `socket_connected` | `Socket`, time | development | adds the socket; ignored for a known ID, except in the event list |
| `socket_updated` | `{id, nsp, data}` or `{id, nsp, transport}` | development | deep-merged into a known socket: a removed object key stays visible, and arrays merge by index, so `["x","y"]` followed by `["z"]` shows `["z","y"]` |
| `socket_disconnected` | `nsp`, `id`, `reason` strings, time | development | removes the socket; `reason` is only shown |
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
| `data` | any JSON | `RemoteSocket.Data`, `{}` when there is none; for the receiving admin's own socket see [Large servers](#large-servers) |
| `handshake` | object | `address`, `headers`, `query`, `issued` (timestamp), `secure`, `time`, `url`, `xdomain` of `RemoteSocket.Handshake` (ROADMAP 2.3, *Accessors*), never `auth` |
| `rooms` | string[] | includes the room of the socket ID; the order has no meaning |

`handshake.address` is the header `cf-connecting-ip`, else `x-forwarded-for`, else the peer
address. A client can forge both headers: the value is for display. `transport` is read when
the record is queued; for a session that is already gone it is `polling`, and the
`socket_disconnected` of its sockets follows.

`ServerStats`:

| Field | Type | Value |
| --- | --- | --- |
| `serverId` | string | key of the server in the UI, see [Server ID](#server-id) |
| `hostname`, `pid` | string, number | of the process |
| `uptime` | number | seconds, fractional |
| `clientsCount`, `pollingClientsCount` | number | open Engine.IO sessions, and those on polling |
| `namespaces` | `{name: string, socketsCount: number}[]` | every registered namespace, sorted by name |
| `aggregatedEvents` | `{timestamp, type, subType?, count}[]` | counts since the previous `server_stats`, one entry per second, type and subtype |

The aggregated types are `rawConnection`, `rawDisconnection` (with the Engine.IO close reason
as `subType`), `packetsIn`, `packetsOut`, `bytesIn` and `bytesOut`. Packets and bytes count
Engine.IO MESSAGE packets with a non-empty payload; bytes exclude the packet type and base64.
`subType` is absent for the other types.

`reason` of `socket_disconnected` is the disconnect reason of ROADMAP 2.3 (*Disconnect
reasons*). `connect timeout` does not occur, because it ends sockets whose CONNECT was not
acknowledged, and these are not reported.

Counting starts when the module admits the first admin client and stops when the last one
leaves. The session and the CONNECT of the first admin client are therefore not counted; its
CONNECT answer and everything after it are, and so are later admin clients.

### Order

- After the CONNECT packet: `session` when the client logged in with credentials, `config`,
  in development mode `all_sockets`, and the first `server_stats`, whose `aggregatedEvents`
  is empty. Nothing precedes the CONNECT packet: the client in the pinned UI drops events
  that arrive before its `connect` handler has registered the listeners.
- `all_sockets` is never empty: it always contains the socket of the admin client that
  receives it. The UI selects its namespace only from this event, and with an empty list the
  Sockets page stays empty.
- `server_stats` every two seconds while an admin client is connected. All clients get the
  same counts.
- A connecting socket: `room_joined` for each room it is in, then `socket_connected`, whose
  `rooms` lists them. The UI ignores the rooms of a socket it does not know.
- An ending socket: `socket_disconnected`, then `room_left` for each of its rooms, in any
  order.
- The events about one socket are in the order of its changes. Between sockets there is no
  order, also not between two sockets of one session.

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

- *Read-only.* With `AllowCommands` false the handler ignores every command before it decodes
  the arguments; `config` alone would be no protection.
- *Arguments.* A command with a missing argument or one of the wrong type, with an empty room
  or an empty event name is ignored, and so is an event of any other name. Additional
  arguments of `join`, `leave` and `_disconnect` are ignored. An acknowledgement, when
  requested, is not sent.
- *Namespace.* `nsp` selects a registered namespace; a command creates none, because the
  application declares its namespaces. `join`, `leave` and `_disconnect` work on the admin
  namespace too. `emit` does not: the module alone sends the events of its namespace.
- *Time.* The commands of one admin client run one after another. Each has a context of its
  own with `CommandTimeout`, which does not end with the socket of the admin, so a client may
  disconnect itself together with others. When it expires, the loop over the local sockets
  and the publication stop, what was applied stays applied and reaches the UI as live
  updates, and the UI gets no error. Commands wait in the handler queue of the socket like
  every event; above its limits the session closes with `handler queue full`, and the UI
  reconnects.
- Each ignored command writes one DEBUG record, each executed one INFO, each failed or
  partial one WARN ([Log records](#log-records)).

### Supported features

The order is that of the pinned instrumentation; the UI only tests for membership.

| `AllowCommands` | Adapter | Production | Development |
| --- | --- | --- | --- |
| false (default) | any | `AGGREGATED_EVENTS` | `AGGREGATED_EVENTS`, `ALL_EVENTS` |
| true | with `SocketCommander`, as the memory adapter | `EMIT`, `JOIN`, `LEAVE`, `DISCONNECT`, `MJOIN`, `MLEAVE`, `MDISCONNECT`, `AGGREGATED_EVENTS` | the same, then `ALL_EVENTS` |
| true | without it | `EMIT`, `AGGREGATED_EVENTS` | `EMIT`, `AGGREGATED_EVENTS`, `ALL_EVENTS` |

`JOIN`, `LEAVE` and `DISCONNECT` need the capability too, because the UI selects one socket
by a room filter, the same operation as the bulk forms.

### Server ID

The UI keys servers by `serverId`, sums the counts of all it has seen, unhealthy ones
included, and removes none by itself. An ID that changes with every start would therefore
count a restarted server twice until the page is reloaded.

- The default is the host name. It survives a restart, and the restarted server replaces its
  old entry.
- Servers that would share it need an explicit `ServerID` each: two processes on one host,
  containers with the same host name, several `Server` values in one process. Within one
  process a second `Instrument` with the default ID returns an error until `Admin.Close` of
  the first. Across processes nothing detects it: the UI then shows the servers as one.

### Differences from the pinned instrumentation

| Upstream | Go | Reason |
| --- | --- | --- |
| `session` precedes the CONNECT packet | every event follows it | see [Order](#order) |
| an admin client gets the `room_joined` and `socket_connected` of its own socket before `config` | its own socket is in `all_sockets` only | the snapshot is taken after its CONNECT packet was written |
| the first `server_stats` comes with the next tick | it follows `config` or `all_sockets` | the dashboard is filled at once |
| development mode and commands are the defaults | production mode, read-only | detailed data and commands are opt-in |
| all headers, `query` and `url` are sent as received | some are omitted or read `[redacted]`, see [Redaction](#redaction) | an admin does not need the credentials of a client |
| `clientId` is the first 12 characters of the Engine.IO session ID | 12 characters of a hash of it | an opaque key is all the UI needs |
| `socket_updated` precedes `socket_connected` for data set in a middleware | not sent; `socket_connected` carries the data | the UI ignores it |
| changing a member of `socket.data` is observed | `SetData` is; mutating the stored value is not | Go values have no change notification |
| the sockets of a closed session: each `socket_disconnected`, then each `room_left` | per socket, see [Order](#order) | each socket ends under its own lock |
| a session that the server closes for a bad packet: reason `forced close`, `forced server close` or `transport error` | `parse error`; `write buffer full` and `handler queue full` for the limits | the reasons of the v2 runtime (ROADMAP 2.3) |
| bulk operations and `all_sockets` follow the order of connection | no order between sockets | the adapter keeps none |
| `namespaces` in the order of creation | sorted by name | stable without a creation order in the API |
| a command to a namespace that does not exist creates it | ignored | see *Namespace* above |
| `emit` works on every namespace | not on the admin namespace | see *Namespace* above |
| `aggregatedEvents` start with the server | with the first admin client | nobody reads the earlier ones |
| the default `serverId` is the host name, in a cluster worker with `#` and the process ID | the host name | see [Server ID](#server-id) |
| arguments of any size are sent | above `MaxPayloadBytes` they are omitted | bounded memory |
| `all_sockets` holds every socket | at most `MaxSockets`, and what fits one message | see [Large servers](#large-servers) |
| a socket record of any size is sent | above half of `MaxEventBytes` with empty `headers`, `query`, `url` and `data` | one record cannot displace the others |

### Comparison with the fixtures

A test of 5L-B runs the actions of each scenario against a Go server and compares the packets
that the admin client receives. A step is identified by its title, which is unique within its
scenario. The scenarios with a mode or options that are not the Go defaults set them
explicitly. The Go server passes with exactly the rules below; any other difference is a
failure, a missing or an additional member of an object included.

**Rules for every step**

| Subject | Rule |
| --- | --- |
| IDs (`id`, a room that is an ID, `clientId`, the session ID) | one-to-one mapping from the label in the fixture to the Go value, the same through the whole scenario |
| event times, dates inside event arguments, `issued`, `time`, `timestamp`, `uptime`, `pid`, `hostname` | type and form only, not the value |
| `serverId` | equal; where the fixture has the default, equal to `hostname` |
| order | equal for the events about one socket, but the `room_left` that follow its `socket_disconnected` are a set; not compared between sockets |
| `all_sockets`, `rooms`, `namespaces`, `aggregatedEvents` | sets; `namespaces` of Go is sorted by name |
| order of object members | not compared |
| `headers`, `query`, `url` | only names the action sets itself are compared, the others depend on the client library; `authorization` and `cookie` must be absent, and names in the default `RedactNames` must have the value `[redacted]`, percent-encoded in `url` |
| `server_stats` | the Go server sends it by its own timer: where the fixture step has none it is ignored, where it has one the last one of the step is compared, once the counts have settled |
| `rawConnection`, `rawDisconnection`, `packetsIn` | the test clients send and close as `socket.io-client` does; per type and subtype, the sum since the previous step with `server_stats` equals the sum of the fixture, whose entries with the timestamp of the step in which the first admin client connects, or an earlier one, are left out |
| `packetsOut` | not compared with the fixture, whose admin events differ in number; the sum of the scenario equals the number of Socket.IO messages, each attachment one more, that all clients of the test received from the CONNECT answer of the first admin client on, up to the last `server_stats` and without it |
| `bytesIn`, `bytesOut` | present and positive in exactly the seconds that have `packetsIn` or `packetsOut` |

**Expected deviations**

| Scenario | Step | Go result |
| --- | --- | --- |
| every one with a successful login | the step in which an admin client connects | in this order CONNECT, `session` where the fixture has it, `config`, `all_sockets` where the fixture has it, `server_stats`; no `room_joined` and no `socket_connected` of the admin's own socket |
| `development` | the session connects to a second namespace | no `socket_updated` |
| `development` | the server deletes a member of data | skipped: `SetData` replaces the whole value and reports it, there is no change of a member |
| `development` | statistics after disconnections; end of the scenario | no `/unknown` in `namespaces` |

## Modes

Production mode sends `session`, `config` and `server_stats` only; it registers no observer.
Development mode adds the per-socket events. It exposes handshakes, socket data and event
arguments of every client to each admin, and its cost grows with the event rate.

The admin namespace is part of what the UI shows: admin sockets appear in `all_sockets`, in
the connection and room events and in `namespaces`, and the Engine.IO counters include their
traffic. Events of the admin namespace are never reported: the observer callback discards
them before any queue, so reporting an event produces no further event. One server has one
instrumentation; a second `Start` for it fails, because two would report each other's events
without end.

## Authentication

### Admission

Only a socket whose own CONNECT passed the check of the module receives an admin event or runs
a command.

- `Instrument` wraps `Options.Adapter`. The wrapped factory, called for the admin namespace,
  registers the middleware, `OnConnect` and `OnRaw` of the module before it returns, and a
  namespace accepts a CONNECT only after its factory returned (ROADMAP 2.2, *Registration in
  the factory*). The namespace therefore never
  exists without the check, whoever creates it. Until `Start` has succeeded the middleware
  rejects every client.
- The middleware marks a socket after a successful check and removes the mark when the context
  of the socket ends, which every end of a socket does at once: a rejection by a later
  middleware, a deadline, or a second CONNECT that ends a pending one (ROADMAP 2.3, *Packets by
  state*). Every send and every command handler tests the mark; a socket without it
  is disconnected and gets nothing.
- The module owns the namespace: a registration of `OnConnect` or `OnRaw` by the application
  fails as a duplicate, and its middleware runs after that of the module.

### Check

- Exactly one of `Authenticate` and `DisableAuth` is set; otherwise `Instrument` returns an
  error. `Start` logs `DisableAuth` at WARN: with it, everyone who can reach the server, and
  every web page of an origin that its transports accept, can use the admin namespace.
- The CONNECT payload is `{username, password}` or `{sessionId}`. A malformed payload is a
  failed login.
- A `sessionId` that the store knows is accepted. Otherwise the credentials are checked when
  the payload has them. A missing or empty username or password is rejected without a call
  of `Authenticate`, so an `AuthFunc` over a directory service never sees an empty password.
  A session ID above 128 bytes is unknown without a call of the store.
- Every failure is the CONNECT_ERROR message `invalid credentials`, the only text for which
  the UI opens its login dialog on a reconnection. To keep it so, the context of the store
  and of `Authenticate` ends one second before `ConnectTimeout`, or after half of it when it
  is below two seconds; a check that has not ended by then is a failure.
- An error of the store on a lookup counts as an unknown session, one of `Authenticate` as a
  failure.
- `BasicAuth` compares SHA-256 digests of the username in constant time and runs bcrypt on
  the password for every username, so that the time of a check does not depend on it. It
  accepts the `$2a$`, `$2b$` and `$2y$` prefixes and rejects a malformed hash at
  construction. At most four checks of one `BasicAuth` value run at once; the others wait
  within their context, so logins cannot take every CPU.
- In development mode at most `MaxDevelopmentClients` clients (default 8) are connected. A
  further one with valid credentials is refused with the CONNECT_ERROR
  `too many admin clients`. The login dialog shows this text. A page that was connected before stays
  disconnected and has to be reloaded, because `socket.io-client` does not repeat a CONNECT
  after a CONNECT_ERROR. Production mode has no limit; a client costs one packet in two
  seconds.

There is no rate limit and no lockout. A client without credentials can guess passwords as
fast as four concurrent bcrypt checks allow and delay other logins by occupying them. Every
failure is logged with the remote address, so that a proxy or a firewall can act on it; a
deployment that is open to the internet limits access to the server's path there, or in its
own `AuthFunc`.

### Sessions

- A login with credentials creates a session: 16 bytes of `crypto/rand` in hex, saved with
  `SessionTTL` (default 24 h) and sent as `session`. The lifetime is fixed at login and is
  not extended by use. If the save fails, the login succeeds without `session`. A login with
  a session ID sends no `session`.
- After a page load the UI holds only the session ID. A page that logged in through the form
  repeats its credentials on a reconnection, which creates another session.
- Credentials and session IDs are never logged, never stored in `SetData` and never sent to
  another admin client. Packets of the admin namespace have an empty preview
  (`PacketInfo.Preview`), also when `PayloadPreviewBytes` is set: `Instrument` adds the
  namespace to `Options.PreviewExclude`, see [Hooks](#hooks-reused-from-stage-24).

A session ID is a bearer token without an identity: the store does not know whose it is, and
the records of commands name the socket, not a user. Changing the password ends neither a
session nor a connection, and a connection may outlast `SessionTTL`. To revoke access:

1. change the credentials, which needs a restart when they are arguments of `BasicAuth`;
2. clear the store: `MemorySessionStore.Clear`, the restart, or the deletion of the keys of a
   shared store, whose sessions survive a restart;
3. end the connections: the restart, or `_disconnect` without a filter on the admin namespace.

### Log records

The module logs through `Namespace.Logger()`.

| Message | Level | Keys |
| --- | --- | --- |
| `admin: authentication disabled` | WARN | `nsp` |
| `admin: login` | INFO | `sid`, `remote_addr`, `by` (`credentials`, `session`, `none`) |
| `admin: login failed` | WARN | `sid`, `remote_addr`, `reason` (`credentials`, `session`, `payload`, `timeout`, `error`, `too many clients`, `not started`), `err` |
| `admin: session store failed` | WARN | `sid`, `err` |
| `admin: command` | INFO | `sid`, `command`, `target`, `room`, `filter`, `sockets` |
| `admin: command failed` | WARN | the same and `err` |
| `admin: command ignored` | DEBUG | `sid`, `command`, `reason` |
| `admin: view truncated` | WARN | `sid`, `shown`, `connected`; once per connection |
| `admin: queue overflow` | WARN | `sid`, `dropped`, `delay` |

`remote_addr` is the peer address of the connection, not a header; behind a proxy it is that
of the proxy.

## Redaction

The handshake never contains `auth`, and its headers never contain `authorization`, `cookie`
and `proxy-authorization` (`socketio.RedactHandshake`). On top of that:

- `RedactNames` lists header and query parameter names, compared without case, whose values
  are replaced by `[redacted]`, in `headers`, `query` and the query string of `url`. The
  default is `DefaultRedactNames()`: `set-cookie`, `referer`, `x-api-key`, `x-auth-token`,
  `x-csrf-token`, `cf-access-jwt-assertion`, `sec-websocket-key`, `access_token`,
  `refresh_token`, `id_token`, `api_key`, `apikey`, `auth`, `jwt`, `password`, `secret`,
  `session`, `token`. It covers common names and is not complete: an application with
  secrets under other names adds them.
- `RedactData` and `RedactArguments` receive the socket data and the event arguments and
  return what is sent. They are nil by default: development mode sends both as they are.
- `handshake.address` is computed after redaction.

Redaction runs on the worker of the admin client, before a record is written.

## Buffering and overflow

The observer callback puts a record into the queue of each admin client and returns. It
sends nothing, runs no application code and does not wait for a client. One worker per admin
client encodes, redacts and sends.

- The queue is bounded by `QueueRecords` (default 8192) and `QueueBytes` (default 8 MiB). It
  holds what is observed from the registration on, during the synchronization too. An event
  counts its arguments and attachments, a room its name, every record 256 bytes more. The
  arguments of an event are copied once and shared by the queues.
- The snapshot is not part of the queue. It is bounded by `MaxSockets` references and their
  room names, and the worker encodes one socket at a time into the one message that carries
  them.
- The worker sends at most half of the outbound budgets of the session, then waits in
  `Socket.Flush`, so that a burst fills the admin queue and not the outbound queue, whose
  overflow closes the session.
- On overflow the queue is discarded and the view of this client is *stale*: the worker logs
  the number of dropped records at WARN, marks the view (see below), waits and synchronizes
  again on the same connection. The new `all_sockets` replaces everything the UI shows, so a
  partial view is never continued. Neither a login nor a reconnection is needed.
- The wait is 1 s after the first overflow and doubles up to 60 s; 60 s without an overflow
  reset it. While it lasts nothing is collected for the client, which still gets
  `server_stats`. A server that is too busy for the UI therefore shows a view that is
  refreshed about once a minute and marked as stale, and spends one snapshot on it.
- A client that reads nothing is ended by the heartbeat of its session (`ping timeout`). Until
  then it holds at most its queue, half of the outbound budget and one `all_sockets`.
- Event arguments above `MaxPayloadBytes` (default 64 KiB) are not copied; `args` is then
  `[name, "[omitted: N bytes]"]`. The same form replaces arguments that the codec cannot nest
  in the admin event.

### Large servers

`all_sockets` is one message and cannot exceed `MaxEventBytes` (default 1 MiB), which holds
about 1000 sockets of browsers. The view of an admin client has at most `MaxSockets` sockets
(default 1000):

- The snapshot takes the admin's own socket and then others, in no particular order, up to
  `MaxSockets`; those whose records do not fit in the message are left out. The view is then
  *truncated*.
- A record above half of `MaxEventBytes` is sent with empty `headers`, `query`, `url` and
  `data`; one that is still above it is left out, except the own socket, which is then listed
  with the room of its ID only.
- Live updates and events are sent for the sockets of the view only. A socket that connects
  joins the view while it has fewer than `MaxSockets`, otherwise the view becomes truncated.
  A socket that was left out does not appear before the next synchronization.
- `server_stats` always has the full counts, so the dashboard and the namespace list of a
  truncated view are right.

The state is shown in the `data` of the admin's own socket, on the page of that socket:

```json
{"adminView": {"state": "truncated", "shown": 1000, "connected": 5000, "dropped": 0}}
```

`state` is `complete`, `truncated` or `stale`, `connected` the number of connected sockets
of the server and `dropped` the number of records dropped since the connection. The member
is absent until the view is first truncated or stale, is sent in `all_sockets`, and in
`socket_updated` before the next `server_stats` after a change. Each admin sees only its own.

### Design load

One server with 10 000 connected sockets, eight development clients with 1000 sockets in each
view, and 1000 records of 1 KiB per second for each client, over polling with a round trip of
100 ms. Under this load a synchronization completes and no queue overflows: 8 MiB hold more
than six seconds of it, and one poll carries up to half of the outbound budget, 512 messages.
Above it the rules of the overflow apply.

### Rejected options

`Instrument` returns an error, naming the option, when

- a number or duration is negative, `Mode` is unknown, or `Namespace` is `/`;
- both or neither of `Authenticate` and `DisableAuth` are set;
- `ServerID` is empty and another instrumentation of the process uses the default;
- in development mode, with the defaults of `socketio.Options` applied:
  `OutboundQueueBytes` is below twice `MaxEventBytes`, so that `all_sockets` would not fit
  half of it; `OutboundQueueGroups` is below 16; `MaxEventBytes` is below 64 KiB;
  `MaxPayloadBytes` is above half of `MaxEventBytes`; `QueueBytes` is below twice
  `MaxPayloadBytes`.

A larger view needs a larger `MaxSockets` and a larger `MaxEventBytes`, which is also the
inbound limit of every client of the server.

## Snapshot and live updates

`Server.Snapshot` returns connected sockets with a *watermark*, and every observed state
change carries a greater one than the change before it. For one admin client in development
mode the worker:

1. sends `session` and `config` and waits in `Socket.Flush`, which returns after the CONNECT
   packet was written: from here on the socket is connected and in every snapshot;
2. attaches the queue of the client, which starts to collect every observation, and registers
   the server's observer when this is the first such client;
3. takes the snapshot, with watermark W and its own socket included;
4. sends `all_sockets` and the first `server_stats`;
5. sends the collected records in order without the state changes at or below W, and then
   the live ones.

A synchronization after an overflow repeats steps 2 to 5.

Attaching before the snapshot makes a missed change impossible; dropping at or below W makes
a repeated one impossible. A repeated `room_joined` would show a socket twice, and a repeated
`socket_connected` would resurrect one that has ended. Event reports and transport upgrades
carry no watermark and are always sent: the first only extend the event list, and an upgrade
is idempotent. Records of one socket are queued in watermark order; those of different
sockets may not be, so the worker compares each record.

The **synchronization boundary** is one read-write lock of the server. Every change of
observed state holds it for reading, from the change to the return of the observer callbacks;
`Snapshot`, `Observe` and `stop` hold it for writing. The rules for the root:

- Observed state is the set of namespaces, the set and state of sockets, room membership and
  `SetData`. Each change happens under the boundary and, for one socket, also under its own
  lock, in the one function that ROADMAP 2.3 gives it (*Membership and data have one path*),
  so the changes of a socket are ordered. Emitting and dispatching do not take the boundary.
- The lock order is: lock of the socket, boundary, and under it the lock of the adapter or
  the locks that `Observer.Notify` takes, which are never held together. A change enters the
  boundary once, and no other lock is acquired inside it, that of the session included.
  `Snapshot` needs neither a socket lock nor a namespace or server lock there: under the write
  lock no writer of that state runs.
- `Observe`, `stop` and `Snapshot` wait until the running callbacks have returned, and while
  they wait every change of the server waits. They are not called from `Notify` or while
  holding a lock that `Notify` takes.
- `Snapshot` calls `Adapter.SocketRooms` under the write lock. It relies on the rule of
  ROADMAP 2.2 that this method neither blocks nor calls `LocalSockets`.
- A socket is in a snapshot, and its connection is reported, once its CONNECT packet is
  queued. Before that nothing about it is reported, so a rejected CONNECT is never seen; the
  report of the connection has the rooms it joined until then.
- Ending a socket marks it closed, removes the membership and reports the disconnection with
  the rooms it was in, inside one read section. There is no separate report for these rooms.
- `ObserveRoomJoined` and `ObserveRoomLeft` report actual changes. `Adapter` does not return
  them, so the root compares with `SocketRooms`, and only while an observer is registered.
- No application code runs under the boundary (ROADMAP 2.3, *No application code under a
  lock*). `Observer.Notify` is the exception named there and keeps its rules: the callback of
  the module takes short locks of its own, does not log, encode or redact, and calls nothing
  of the server. `Data` is encoded by `Socket.Snapshot` later and may be newer than W, which
  the following `ObserveDataUpdated` repeats.

The module keeps the same order. One mutex serializes the arrival of the first development
client with `Observe` and the departure of the last with `stop`; `Notify` never takes it. The
list of clients is replaced as a whole and read by `Notify` without a lock, and the lock of
each queue is held only to append or to take records. The worker holds none of them when it
calls `Snapshot`.

A snapshot pauses connects, disconnects, room changes and `SetData` of the whole server while
it copies the rooms of up to `MaxSockets` sockets. A `Join` or `SetData` that waits for it
holds the lock of its socket, so emits to that socket, the rest of a broadcast that reaches it
and the reader of its session, which processes acknowledgements and PONG, wait as long.
Stage B1 measures the pause ([Verification](#verification)).

## Lifecycle

`Instrument` is called before `NewServer`: it adds hooks and wraps the adapter factory.
`Start` creates the admin namespace and admits clients. Goroutines and the ticker exist only
while an admin client is connected, and the observer is registered only while one is connected
in development mode. Without one, the hooks keep the number of polling sessions and the
transport of each session, and nothing else.

- One `Instrument` belongs to one server. `Start` returns an error for a server that was not
  built from the returned options, for a second `Start`, and for a second server built from
  the same options, whose admin namespace cannot be created. The hooks cannot tell two such
  servers apart, so until then the counts mix both.
- A worker starts in `OnConnect` and follows `Socket.Context`, not `OnDisconnect`. Both report
  every end after an `OnConnect` that returned nil, one before the CONNECT ack included, but
  `OnDisconnect` runs only after the command that is running has returned.
- `Server.Shutdown` and `Server.Close` end the admin clients like all others, at the
  transport, and the UI reconnects to the restarted server. A page that logged in through the
  form repeats its credentials. After a page load it has only the session ID, which
  `NewMemorySessionStore` forgets with the process: the UI then stops at the login dialog.
  With a shared store it logs in.
- `Admin.Close` stops the instrumentation of a running server: it rejects later connections,
  ends the admin sockets with a DISCONNECT, after which the UI does not reconnect, waits for
  the workers, releases the observer and the default server ID. It is idempotent and works
  before `Start` and after the end of the server.
- After `Admin.Close` returned, no goroutine of the module remains. `Server.Shutdown` that
  returned nil waited for the callbacks, but not for the workers, and `Server.Close` waits
  for neither; the workers end by themselves right after. An application that has to know
  calls `Admin.Close` after them.
- `Admin.Close` waits for a worker that may run `RedactData`, `RedactArguments` or a
  `MarshalJSON` of the application. It must not be called from one of them.

## Connecting the UI

The server URL in the UI has no namespace; the namespace, the path (default `/socket.io`)
and WebSocket-only are advanced options. The UI requests with credentials, polling first.

- By default both transports serve browsers of the same origin only. A UI on another origin,
  the hosted one included, needs `polling.Transport.CheckOrigin` to accept that origin, which
  adds `Access-Control-Allow-Origin` with the origin and `Access-Control-Allow-Credentials`,
  and `websocket.Transport.CheckOrigin` too. Without the first the UI cannot connect, unless
  the WebSocket-only option is set; without the second it stays on polling. Accept the exact
  origin, for example `https://admin.socket.io`, not every origin.
- `CheckOrigin` applies to the whole server, not to the admin namespace: an accepted origin
  gets access with the cookies of the browser to every namespace. A self-hosted UI on the
  origin of the application needs no additional origin.
- With `DisableCORS` the proxy or middleware that adds the CORS headers has to send both.
- The hosted UI is an HTTPS page, so the browser requires HTTPS of the server, except on
  `localhost`.
- The UI starts to reconnect by itself only after its first successful connection; before that
  a failure leaves the login dialog open.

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
	Watermark Watermark // of a state change; zero for the two event kinds
	Time      time.Time
	Info      SocketInfo // only Namespace is set for ObserveNamespaceCreated
	Socket    *Socket    // nil for ObserveNamespaceCreated
	// Rooms are the rooms of the socket when it connected or ended; owned by the observer.
	// They are not reported as joined or left.
	Rooms  []Room
	Room   Room   // of ObserveRoomJoined and ObserveRoomLeft
	Reason string // of ObserveSocketDisconnected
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
// that is running may still end. stop is idempotent. Observe returns an error matching
// ErrNamespaceClosed once shutdown has begun.
//
// Observe and stop wait for the running Notify calls, and every state change of the server
// waits meanwhile. Do not call them from Notify or while holding a lock that Notify takes:
// the server would stop.
func (s *Server) Observe(o Observer) (stop func(), err error)

// Snapshot is the state after every change up to Watermark and none after it.
type Snapshot struct {
	Watermark  Watermark
	Namespaces []NamespaceInfo  // all of them, sorted by name, with their full counts
	Sockets    []SocketSnapshot // connected sockets, up to the limit
}

// SocketSnapshot is a connected socket. Socket.Snapshot encodes its handshake and data; the
// data may be newer than the watermark, Rooms are those at it.
type SocketSnapshot struct {
	Info   SocketInfo
	Socket *Socket
	Rooms  []Room
}

// Snapshot returns at most limit connected sockets, those of include first, the others in no
// particular order. A limit below 1 is none. No connect, disconnect, room change or SetData
// of the server completes while it copies their rooms.
//
// Like Observe it waits for the running Notify calls: do not call it from Notify or while
// holding a lock that Notify takes.
func (s *Server) Snapshot(limit int, include ...*Socket) Snapshot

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
// to the transport; those of a socket whose CONNECT is not answered yet wait for the answer.
// It returns the error of ctx, or one matching ErrSocketClosed.
func (s *Socket) Flush(ctx context.Context) error

// SendPacket broadcasts the EVENT p, without an acknowledgement ID, to the selection.
func (b BroadcastOperator) SendPacket(ctx context.Context, p parser.Packet) (BroadcastResult, error)

// MemoryAdapter is the AdapterFactory that a nil Options.Adapter selects.
func MemoryAdapter(ctx context.Context, nsp *Namespace) (Adapter, error)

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
// Socket.Disconnect and Socket.Close, and holds no lock that AddAll, Del, DelAll or
// SocketRooms needs during a call. A socket that is gone yields ErrSocketClosed.
type LocalCommander interface {
	Join(sid SocketID, rooms []Room) error
	Leave(sid SocketID, rooms []Room) error
	Disconnect(sid SocketID, closeSession bool) error
}
```

`MemoryAdapter` is declared by stage B3, the others by B1 and B2. `Instrument` relies on ROADMAP
2.2, *Registration in the factory*: what the wrapped factory registers on the namespace it
receives is in force for the first CONNECT.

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
  and before `OnDisconnect` ran, so an admin may disconnect itself. For a socket whose CONNECT
  is not answered yet the disconnection is recorded, as `Socket.Disconnect` does then (ROADMAP
  2.3, *Choices of the runtime*), and the socket is counted. A socket whose handler still runs
  counts toward the 64 ended sockets of its session; above them the session closes (ROADMAP
  2.3, *Resource limits*), also for `closeSession` false.
- The memory adapter never publishes. Built over a `LocalSockets` without `LocalCommander`, it
  returns an error matching `errors.ErrUnsupported`.

**Fire points.** `ObserveEventReceived` fires on the reader for each EVENT of an open socket,
before it is queued for the handler, handled or not. `ObserveEventSent` fires once per
recipient when the event enters the queue of the socket; for an event held behind a pending
CONNECT that is when the CONNECT packet is queued, after `ObserveSocketConnected`.
Acknowledgements and control packets are not events. Without an observer the cost is one
atomic load per event and no allocation, and one uncontended read lock per state change.

| Choice | Reason |
| --- | --- |
| one `Observation` struct and one callback | one queue keeps the order; kinds and fields are additive |
| `Observe` and `Snapshot` separate | one observer serves many admins; observing first and comparing watermarks gives the guarantee of an atomic pair |
| `Rooms` at the connection and at the end | one record for each; a rejected CONNECT leaves no trace |
| `Socket` in the observation and the snapshot, encoded later | encoding calls `MarshalJSON` of the application, which must not run under a lock, and one encoded socket at a time bounds the memory |
| `limit` and `include` of `Snapshot` | the pause and the memory follow the view, not the server; the admin's own socket is always in it |
| `Packet` borrowed | its `Data` is the wire form of `args`; the server copies nothing for observers |
| `Watermark` is a number per server | comparable and encodable; the module adds `serverId` |
| `Namespaces` beside `Snapshot` | production mode needs the counts every two seconds, not the sockets, and it takes no write lock |
| `Commands` instead of methods on `BroadcastOperator` | one accessor both detects and calls the capability |
| `CommandResult` instead of `BroadcastResult` | the count means applied, not enqueued |
| `LocalCommander` | an adapter that changed its own membership would bypass the socket lock and the boundary; `LocalSockets` is frozen |
| `Flush` | flow control for a sender faster than its client; it also tells the module that the CONNECT packet was written |
| `BroadcastOperator.SendPacket` | a typed event has a fixed number of arguments, `emit` any |
| `MemoryAdapter` | a factory that wraps `Options.Adapter`, as `Instrument` returns, can call the default |

### Hooks reused from stage 2.4

| Need | Source |
| --- | --- |
| `rawConnection`, sessions by transport | `engineio.Hooks.SessionOpen` |
| `rawDisconnection`, sessions by transport | `engineio.Hooks.SessionClose` |
| transport of a session, `socket_updated` with `transport` | `engineio.Hooks.UpgradeEnd` without an error; the module maps the SID to the sockets it knows from observations |
| packet and byte counts | `engineio.Hooks.PacketRead` and `PacketWrite`, `PacketInfo.Bytes` of MESSAGE packets |
| `clientsCount` | `Server.Count` |

The module relies on two rules of ROADMAP 2.4: `PacketRead` and `PacketWrite` fire for every
packet, with the size of the payload without the packet type and before base64 in
`PacketInfo.Bytes` (2.4E); and the packets of a namespace in `socketio.Options.PreviewExclude`
have an empty `PacketInfo.Preview` in both directions (2.4S). `Instrument` adds the admin
namespace to that list, because its `session` event carries a credential.

The Socket.IO hooks do not suffice. `ConnectEnd` and `Disconnect` run outside the boundary,
the second only after the running handler returned, so they cannot be ordered against a
snapshot; `EventStart` and `MessageQueued` carry no arguments; no hook reports rooms or data.

### Extension by stage 5C

The cluster stage adds, without changing a declaration above:

- an optional adapter interface that carries a node's `Snapshot` and state changes, for which
  a watermark counts within one node and one process lifetime;
- an accessor from `Namespace` to its server, `Namespace.Server`, because an adapter factory
  receives only the namespace, while `Observe` and `Snapshot` belong to the server;
- an instance identity, chosen at random by each `Start`, which qualifies the watermarks
  between nodes. It is not the `serverId`, which survives a restart, and is not sent to the UI;
- `SocketCommander` in the Redis and NATS adapters, with `Published` set;
- a `SessionStore` over Redis.

## Module contrib/admin

Contract of 5L-B, not declared yet. The module path is
`github.com/sshaplygin/go-socket.io/v2/contrib/admin/v2`; it depends on the root module and
`golang.org/x/crypto/bcrypt`.

```go
package admin

// Instrument returns a copy of opts for one call of NewServer, with the hooks of the module
// chained after its own, its adapter factory wrapped and the admin namespace excluded from
// packet previews. It validates both arguments and
// starts nothing.
func Instrument(opts socketio.Options, cfg Options) (socketio.Options, *Admin, error)

type Admin struct{ /* unexported */ }

// Start creates the admin namespace of srv and admits clients. It fails when NewServer did
// not build srv from the options that Instrument returned, or when it was called before.
// ctx bounds the creation of the namespace.
func (a *Admin) Start(ctx context.Context, srv *socketio.Server) error

// Close ends the admin clients, rejects later ones and waits until no goroutine of the
// module remains. It is idempotent. Do not call it from RedactData, RedactArguments or a
// MarshalJSON method of socket data: it waits for them.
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
	ServerID  string // the host name; must differ between servers and survive a restart

	Authenticate AuthFunc // required unless DisableAuth is true
	DisableAuth  bool
	Sessions     SessionStore  // NewMemorySessionStore()
	SessionTTL   time.Duration // 24 h

	Mode           Mode          // ModeProduction
	AllowCommands  bool          // false: read-only
	CommandTimeout time.Duration // 5 s

	MaxDevelopmentClients int // 8
	MaxSockets            int // 1000 in the view of a development client, its own included
	QueueRecords          int // 8192 for each development client
	QueueBytes            int // 8 MiB for each development client
	MaxPayloadBytes       int // 64 KiB

	RedactNames     []string // nil: DefaultRedactNames(); an empty slice redacts none
	RedactData      func(namespace string, data json.RawMessage) json.RawMessage
	RedactArguments func(namespace, event string, args parser.Arguments) parser.Arguments
}

func DefaultRedactNames() []string

// AuthFunc reports whether the credentials are valid; neither is empty. It must take the same
// time for an unknown username as for a wrong password. ctx ends before
// socketio.Options.ConnectTimeout; a later result is ignored.
type AuthFunc func(ctx context.Context, username, password string) (bool, error)

// BasicAuth accepts one username with a bcrypt hash of its password. At most four checks of
// the returned AuthFunc run at once.
func BasicAuth(username string, bcryptHash []byte) (AuthFunc, error)

// SessionStore keeps login sessions. Implementations are safe for concurrent use and honour
// ctx. A session is unknown once ttl has passed since SaveSession.
type SessionStore interface {
	SaveSession(ctx context.Context, id string, ttl time.Duration) error
	SessionExists(ctx context.Context, id string) (bool, error)
}

// MemorySessionStore is a SessionStore of this process. It keeps at most 10 000 sessions
// and drops those that expire first.
type MemorySessionStore struct{ /* unexported */ }

func NewMemorySessionStore() *MemorySessionStore

func (s *MemorySessionStore) SaveSession(ctx context.Context, id string, ttl time.Duration) error
func (s *MemorySessionStore) SessionExists(ctx context.Context, id string) (bool, error)

// Clear forgets every session. It ends no connection.
func (s *MemorySessionStore) Clear()
```

| Choice | Reason |
| --- | --- |
| `Instrument` before `NewServer`, `Start` after | hooks are fixed at `NewServer`, the session counters must see every session, and the admin namespace never exists without its check |
| `AllowCommands` and `ModeProduction` as zero values | the zero `Options` is read-only and sends no client data |
| `AuthFunc` | other user stores without a new option |
| the store gets the TTL and the plain session ID | expiry works in Redis; 5C can share the key format of a Node store |
| no `Delete` in `SessionStore` | the UI has no logout; an optional interface can add it |
| `RedactNames` beside two functions | the common case needs no JSON editing |
| no option for proxy headers | the address is for display and matches the UI's reference |
| `MaxSockets` and `MaxDevelopmentClients` | memory and the pause of a snapshot do not grow with the server or with the number of open pages |

## Verification

Stage 5L-B adds these tests to those of its table in [ROADMAP.md](ROADMAP.md); all run under
`-race`.

| Subject | Stage | Test |
| --- | --- | --- |
| admission | B3 | clients send CONNECT without credentials and a command while the application creates the namespace and `Start` runs: none is accepted and no command runs |
| boundary | B1, B4 | the last observer (B1) or development client (B4) leaves and the first one arrives, repeatedly, while sockets connect, join, leave and end: no deadlock, no duplicate, no missed change |
| pause | B1 | `BenchmarkServerSnapshot`: `Server.Snapshot(1000)` with 1000, 10 000 and 100 000 connected sockets of three rooms, reporting its duration and the longest `Join` meanwhile |
| convergence | B4 | the [design load](#design-load), whose sockets exceed `QueueRecords`: the synchronization completes without an overflow |
| overload | B4 | ten times the event rate: the waits grow to 60 s, memory stays within the bounds, and the view is right after the load ends |
| truncation | B4 | more sockets than `MaxSockets`: live updates only for the view, the own socket in it, the full counts in `server_stats` |
| fixtures | B3, B4 | [Comparison with the fixtures](#comparison-with-the-fixtures); commands with wrong arguments, `AllowCommands` with an adapter without `SocketCommander` and every rejected option have tests without a fixture |
| browser | B5 | the pinned UI: the admin is the only client, then an application client connects and both namespaces can be selected; a truncated and a stale view; a second `all_sockets` on one connection; a restart with the default server ID, after which the totals are those of one server; a refused client; page load before and after a restart |
