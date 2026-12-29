# Admin UI fixtures

Each `*.json` file is one scenario: the Socket.IO packets that an admin client sends to and
receives from the official instrumentation, `@socket.io/admin-ui` 0.5.1, on a `socket.io`
4.8.4 server. `package-lock.json` pins the dependency tree.
[docs/ADMIN_UI.md](../../../../docs/ADMIN_UI.md) is the contract the fixtures belong to and
says how a Go server is compared with them.

| File | Scenario |
| --- | --- |
| `development.json` | development mode with commands: password login, connections over WebSocket and polling, a transport upgrade, forwarded addresses, rooms, data, events with binary arguments and acknowledgements, the four commands for one socket, a room and a whole namespace, disconnections, statistics, login with the session ID |
| `development-read-only.json` | development mode, `readonly`: the commands have no effect |
| `production.json` | production mode with commands |
| `production-read-only.json` | production mode, `readonly` |
| `authentication.json` | five rejected logins, then an accepted one |
| `no-authentication.json` | `auth: false`, another namespace, the default mode and `serverId` |

In both read-only scenarios an application client connects to `/` before the first step.

Go tests without a fixture cover what the instrumentation has no counterpart for or does not
define: `AllowCommands` with an adapter without `SocketCommander`, wrong arguments of a
command, truncated and stale views, and limits.

## Format

| Member | Meaning |
| --- | --- |
| `instrument` | the options of `instrument()`; of `auth` only the type. The credentials are in `record.mjs` |
| `statsInterval` | the period of the statistics timer in milliseconds; the recorder fires the timer itself |
| `steps` | the actions in order |
| `steps[].step` | title of the action, unique in its scenario: the key of the step |
| `steps[].sent` | packets the admin client sent; absent when there are none |
| `steps[].received` | packets the admin client received; empty when nothing is sent |
| `type` | name of the packet type: `CONNECT`, `DISCONNECT`, `EVENT`, `ACK`, `CONNECT_ERROR`, `BINARY_EVENT`, `BINARY_ACK` |
| `nsp`, `id` | namespace, and the acknowledgement ID when the packet has one |
| `data` | the decoded JSON payload with its member order kept: `JSON.stringify(data)` is the text on the wire, which the recorder checks for every packet |
| `attachments` | the binary attachments in base64, in order |

`sent` and `received` are each in wire order. Their order relative to each other is not
recorded, and neither is the traffic of application clients. The step of the second login in
`development.json` and those after it have the packets of the second admin client only. What a
step does exactly, with its headers, query, `auth` and room names, is in `record.mjs`.

## Recording

CI does not run this recorder. Node 20 or later is needed. Run from the repository root:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix v2/contrib/admin/testdata
npm test --prefix v2/contrib/admin/testdata         # compares byte for byte
npm run record --prefix v2/contrib/admin/testdata   # rewrites the fixtures
```

The recorder listens on a free port of 127.0.0.1. It fails when a step receives other packets
than it lists. After each step it waits 100 ms for additional ones, and a packet that comes
still later fails the next step. Every scenario ends with a wait of 500 ms and a statistics
packet, which must be the only one, so this also holds for the last action.

The result does not depend on the run. The clock starts at 2026-01-01T00:00:00Z and advances
one second per step; the time zone, hostname, process ID and uptime are constants. In the
recorded text the port becomes 50000, `sec-websocket-key` a constant, the session ID
`0123456789abcdef`, and socket and client IDs labels such as `sio-web` and `eio-web`, padded
to the original length, because the byte counts of `server_stats` include them.
