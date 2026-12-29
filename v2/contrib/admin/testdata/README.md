# Admin UI fixtures

Each `*.json` file is one scenario: the Socket.IO packets that an admin client sends to and
receives from the official instrumentation, `@socket.io/admin-ui` 0.5.1, on a `socket.io`
4.8.4 server. `package-lock.json` pins the dependency tree.
[docs/ADMIN_UI.md](../../../../docs/ADMIN_UI.md) is the contract the fixtures belong to.

| File | Scenario |
| --- | --- |
| `development.json` | development mode with commands: password login, connections over WebSocket and polling, a transport upgrade, rooms, data, events with binary arguments and acknowledgements, every command, disconnections, statistics, login with the session ID |
| `development-read-only.json` | development mode, `readonly`: the commands have no effect |
| `production.json` | production mode with commands |
| `production-read-only.json` | production mode, `readonly` |
| `authentication.json` | five rejected logins |
| `no-authentication.json` | `auth: false`, another namespace, the default mode and `serverId` |

`steps` lists the packets of each action in wire order. `data` is the decoded JSON payload,
whose member order is kept: `JSON.stringify(data)` is the text on the wire, which the
recorder checks for every packet. `attachments` holds binary attachments in base64. A step
with an empty `received` records that nothing is sent. `statsInterval` is the timer period in
milliseconds; the recorder fires the timer itself.

## Recording

CI does not run Node. Node 20 or later is needed. Run from the repository root:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix v2/contrib/admin/testdata
npm test --prefix v2/contrib/admin/testdata         # compares byte for byte
npm run record --prefix v2/contrib/admin/testdata   # rewrites the fixtures
```

The recorder listens on a free port of 127.0.0.1. It fails when a step receives other events
than it lists.

The result does not depend on the run. The clock starts at 2026-01-01T00:00:00Z and advances
one second per step; the time zone, hostname, process ID and uptime are constants. In the
recorded text the port becomes 50000, `sec-websocket-key` a constant, the session ID
`0123456789abcdef`, and socket and client IDs labels such as `sio-web` and `eio-web`, padded
to the original length, because the byte counts of `server_stats` include them.
