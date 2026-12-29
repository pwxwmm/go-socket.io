# Tracing example

A chat server on go-socket.io v2 that exports OpenTelemetry traces, a Jaeger instance to
look at them and a scenario for the official `socket.io-client` 4.x.

```sh
docker compose up -d      # Jaeger: UI on http://localhost:16686, OTLP on 4318
go run .                  # the server, on http://127.0.0.1:8080 (ADDR)
npm install && node client.mjs
```

`client.mjs` connects over polling with an upgrade, WebSocket only and polling only. Each
time it checks authentication, an acknowledged event, a broadcast, a handler error and a
binary upload, and it exits with an error on any difference.

In Jaeger, select the service `go-socket.io-chat`. A chat message is one trace:

```text
socketio.event /chat message
├── chat.save                        a span of the application
├── socketio.emit /chat confirm      from the emit to the client's acknowledgement
└── socketio.broadcast /chat message
```

The event links to the `engineio.handshake` span of its session. A `traceparent` header on
the handshake request makes that span a child of the caller's trace.

The exporter reads the standard `OTEL_EXPORTER_OTLP_ENDPOINT` variable.
