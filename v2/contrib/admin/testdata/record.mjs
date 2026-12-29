// Records the wire traffic between an admin client and the official instrumentation,
// @socket.io/admin-ui, on a real Node server. Without arguments it compares the result
// with the *.json fixtures; with --write it replaces them. See README.md.
import assert from "node:assert/strict";
import crypto from "node:crypto";
import fs from "node:fs";
import { createServer } from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { instrument } from "@socket.io/admin-ui";
import { Server } from "socket.io";
import { io as connect } from "socket.io-client";

// Everything volatile is fixed at its source, so that lengths, and with them the byte
// counters of server_stats, are fixed too. IDs, the port and Sec-WebSocket-Key have a
// constant length and are replaced in the recorded text.
process.env.TZ = "UTC";
const RealDate = Date;
let now;
globalThis.Date = class Date extends RealDate {
  constructor(...args) {
    if (args.length === 0) super(now);
    else super(...args);
  }
  static now() {
    return now;
  }
};
os.hostname = () => "node-a";
process.uptime = () => 12.345678901;
Object.defineProperty(process, "pid", { value: 4242 });

const username = "admin";
const password = "changeit"; // the example of the upstream README
const auth = {
  type: "basic",
  username,
  password: "$2b$10$heqvAkYMez.Va6Et2uXInOnkCT6/uQj1brkrbyG3LpopDklcq7ZOS",
};
const credentials = { username, password };

const realSleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function until(what, condition) {
  for (let i = 0; !condition(); i++) {
    assert.ok(i < 1000, `timeout: ${what}`);
    await realSleep(5);
  }
}

const packetTypes = ["CONNECT", "DISCONNECT", "EVENT", "ACK", "CONNECT_ERROR", "BINARY_EVENT", "BINARY_ACK"];

// Traffic collects the Socket.IO packets of one direction. The text of a packet is stored
// decoded, after a check that the decoded form reproduces it byte for byte.
class Traffic {
  packets = [];
  #missing = 0;

  add(data) {
    if (typeof data !== "string") {
      assert.ok(this.#missing > 0, "attachment without a packet");
      this.#missing--;
      this.packets.at(-1).attachments.push(Buffer.from(data).toString("base64"));
      return;
    }
    assert.equal(this.#missing, 0, "packet inside a binary message");
    const [, type, count, nsp, id, json] = /^(\d)(?:(\d+)-)?(\/[^,]*),(\d+)?(.*)$/s.exec(data);
    const packet = { type: packetTypes[type], nsp };
    if (id) packet.id = Number(id);
    if (json) packet.data = JSON.parse(json);
    if (count) packet.attachments = [];
    this.#missing = Number(count ?? 0);
    assert.equal(data, `${type}${count ? `${count}-` : ""}${nsp},${id ?? ""}${json ? JSON.stringify(packet.data) : ""}`);
    this.packets.push(packet);
  }

  names() {
    return this.packets.map(({ type, data }) => (type === "EVENT" || type === "BINARY_EVENT" ? data[0] : type));
  }

  get complete() {
    return this.#missing === 0;
  }
}

class Scenario {
  constructor(name, options) {
    this.name = name;
    this.options = options;
    this.steps = [];
    this.replace = [];
    this.clients = [];
  }

  async start(setup) {
    this.http = createServer();
    this.io = new Server(this.http, {
      cors: { origin: ["https://admin.socket.io"], credentials: true },
      pingTimeout: 600_000, // the client compares it with the clock, which the steps advance
    });
    setup?.(this.io);
    // The timer of the instrumentation is driven by the steps.
    const realSetInterval = globalThis.setInterval;
    globalThis.setInterval = (callback, delay) => {
      this.stats = callback;
      this.statsInterval = delay;
      return { unref() {} };
    };
    try {
      instrument(this.io, this.options);
    } finally {
      globalThis.setInterval = realSetInterval;
    }
    await new Promise((resolve) => this.http.listen(0, "127.0.0.1", resolve));
    const { port } = this.http.address();
    assert.equal(String(port).length, 5);
    this.url = `http://127.0.0.1:${port}`;
    this.replace.push([`127.0.0.1:${port}`, "127.0.0.1:50000"]);
  }

  // id replaces a random ID of the reference by a label of the same length.
  id(value, label) {
    this.replace.push([value, label.padEnd(value.length, "-").slice(0, value.length)]);
  }

  // client connects an application client to nsp; its Engine.IO session is new.
  async client(name, nsp = "/", { transport = "websocket", upgrade = false, ...options } = {}) {
    const socket = connect(this.url + nsp, {
      forceNew: true,
      reconnection: false,
      timestampRequests: false,
      transports: upgrade ? ["polling", "websocket"] : [transport],
      upgrade,
      ...options,
    });
    this.clients.push(socket);
    await until(`${name} connected`, () => socket.connected);
    this.id(socket.id, `sio-${name}`);
    this.id(socket.io.engine.id.slice(0, 12), `eio-${name}`);
    return socket;
  }

  // second connects the session of socket to another namespace.
  async second(name, socket, nsp) {
    const other = socket.io.socket(nsp);
    await until(`${name} connected`, () => other.connected);
    this.id(other.id, `sio-${name}`);
    return other;
  }

  // step runs action one second after the previous step and records what the admin client
  // sent and received. expected lists the received events and packets in order. The title is
  // the key of the step in its scenario. A packet that arrives after a step has ended fails
  // the next one.
  async step(title, expected, action) {
    assert.ok(!this.steps.some(({ step }) => step === title), `duplicate step: ${title}`);
    assert.deepEqual(this.received?.names() ?? [], [], `${this.name}: late packet before ${title}`);
    now += 1000;
    const received = (this.received = new Traffic());
    const sent = (this.sent = new Traffic());
    await action();
    await until(`${this.name}: ${title}: ${expected} got ${received.names()}`, () => received.packets.length >= expected.length && received.complete);
    await realSleep(100); // anything more is unexpected
    assert.deepEqual(received.names(), expected, `${this.name}: ${title}`);
    const step = { step: title };
    if (sent.packets.length) step.sent = sent.packets;
    step.received = received.packets;
    this.steps.push(step);
    this.sent = new Traffic();
    this.received = new Traffic();
  }

  // admin starts the connection of an admin client, as the UI does, without waiting.
  admin(name, handshake, nsp = "/admin") {
    const socket = connect(this.url + nsp, {
      forceNew: true,
      reconnection: false,
      timestampRequests: false,
      transports: ["websocket"],
      autoConnect: false,
      auth: handshake,
    });
    this.clients.push(socket);
    socket.on("connect", () => {
      this.id(socket.id, `sio-${name}`);
      this.id(socket.io.engine.id.slice(0, 12), `eio-${name}`);
    });
    socket.connect();
    const { engine } = socket.io;
    engine.on("data", (data) => this.received?.add(data));
    engine.on("packetCreate", ({ type, data }) => type === "message" && this.sent?.add(data));
    return socket;
  }

  // finish waits for late packets of the last action, then ends the scenario with one more
  // statistics packet: it must be the only one that follows.
  async finish() {
    await realSleep(500);
    await this.step("end of the scenario", ["server_stats"], () => this.stats());
    assert.deepEqual(this.received.names(), []);
    this.sent = this.received = undefined;
    for (const socket of this.clients) socket.disconnect();
    await this.io.close();
    const { auth, ...options } = this.options;
    let text = JSON.stringify(
      {
        instrument: { ...options, auth: auth ? { type: auth.type } : auth },
        statsInterval: this.statsInterval,
        steps: this.steps,
      },
      null,
      2,
    );
    for (const [from, to] of this.replace) text = text.replaceAll(from, to);
    text = text.replaceAll(/("sec-websocket-key": )"[^"]{24}"/g, '$1"AAAAAAAAAAAAAAAAAAAAAA=="');
    return `${text}\n`;
  }
}

const tick = (s) => () => s.stats();

async function development() {
  const s = new Scenario("development", { auth, mode: "development", serverId: "server-1" });
  await s.start((io) => {
    io.of("/chat").use((socket, next) => {
      socket.data.role = "member"; // set before the connection
      next();
    });
  });
  const { io } = s;
  const find = (socket) => io.of("/").sockets.get(socket.id);
  let admin, web, poll, chat;

  await s.step("admin connects with username and password", ["session", "room_joined", "CONNECT", "socket_connected", "config", "all_sockets"], () => {
    admin = s.admin("admin", credentials);
    admin.once("session", (id) => s.id(id, "0123456789abcdef"));
  });
  await s.step("statistics", ["server_stats"], tick(s));
  await s.step("a WebSocket client connects", ["room_joined", "socket_connected"], async () => {
    web = await s.client("web", "/", {
      auth: { token: "secret" },
      query: { room: ["a", "b"], user: "web", token: "secret" },
      extraHeaders: {
        authorization: "Bearer secret",
        cookie: "session=secret",
        "x-forwarded-for": "203.0.113.7",
      },
    });
  });
  await s.step("the session connects to a second namespace", ["room_joined", "socket_updated", "socket_connected"], async () => {
    chat = await s.second("chat", web, "/chat");
  });
  await s.step("a client connects with polling and upgrades", ["room_joined", "socket_connected", "socket_updated"], async () => {
    poll = await s.client("poll", "/", { upgrade: true });
  });
  await s.step("a polling client connects", ["room_joined", "socket_connected"], () => s.client("stay", "/", { transport: "polling" }));
  await s.step("statistics with clients", ["server_stats"], tick(s));

  await s.step("a socket joins two rooms", ["room_joined", "room_joined"], () => find(web).join(["red", "blue"]));
  await s.step("a socket joins a room again", [], () => find(web).join("red"));
  await s.step("a socket leaves a room", ["room_left"], () => find(web).leave("blue"));
  await s.step("the server sets data", ["socket_updated"], () => {
    find(web).data.user = { name: "alice", tags: ["x"] };
  });
  await s.step("the server changes a member of data", ["socket_updated"], () => {
    find(web).data.user.name = "bob";
  });
  await s.step("the server deletes a member of data", [], () => {
    delete find(web).data.user;
  });

  await s.step("a second socket joins a room", ["room_joined"], () => find(poll).join("red"));

  await s.step("the client emits", ["event_received"], () => web.emit("hello", 1, "2", { three: [3] }, null));
  await s.step("the client emits without arguments", ["event_received"], () => web.emit("ping"));
  await s.step("the client emits with an acknowledgement", ["event_received"], () => web.emit("ask", "q", () => {}));
  await s.step("the client emits binary arguments", ["event_received"], () => web.emit("upload", Buffer.from([1, 2, 3]), { nested: Buffer.from([4]) }, "end"));
  await s.step("the client emits in the second namespace", ["event_received"], () => chat.emit("message", "hi"));

  await s.step("the server emits", ["event_sent"], () => find(web).emit("hello", 1, "2", { at: new Date(now) }));
  await s.step("the server emits with an acknowledgement", ["event_sent"], () => find(web).emit("ask", "q", () => {}));
  await s.step("the server emits binary arguments", ["event_sent"], () => find(web).emit("file", Buffer.from([1, 2, 3]), { nested: Buffer.from([4]) }));
  await s.step("the server broadcasts to a room", ["event_sent", "event_sent"], () => io.to("red").emit("news", "red only"));
  await s.step("the server broadcasts to every socket", ["event_sent", "event_sent", "event_sent"], () => io.emit("news", "all"));

  // The UI selects one socket, the sockets of a room or, without a filter, a namespace.
  await s.step("command: join one socket", ["room_joined"], () => admin.emit("join", "/", "green", web.id));
  await s.step("command: leave one socket", ["room_left"], () => admin.emit("leave", "/", "green", web.id));
  await s.step("command: join without a filter", ["room_joined", "room_joined", "room_joined"], () => admin.emit("join", "/", "all"));
  await s.step("command: leave a room", ["room_left", "room_left", "room_left"], () => admin.emit("leave", "/", "all"));
  await s.step("command: join the sockets of a room", ["room_joined", "room_joined"], () => admin.emit("join", "/", "vip", "red"));
  await s.step("command: leave the sockets of a room", ["room_left", "room_left"], () => admin.emit("leave", "/", "vip", "red"));
  await s.step("command: join with an empty filter", ["room_joined", "room_joined", "room_joined"], () => admin.emit("join", "/", "empty", ""));
  await s.step("command: leave with a null filter", ["room_left", "room_left", "room_left"], () => admin.emit("leave", "/", "empty", null));
  await s.step("command: emit to a room", ["event_sent", "event_sent"], () => admin.emit("emit", "/", "red", "notice", "text", { n: 1 }));
  await s.step("command: emit without a filter", ["event_sent"], () => admin.emit("emit", "/chat", undefined, "notice"));
  await s.step("command: emit binary arguments", ["event_sent"], () => admin.emit("emit", "/", web.id, "blob", Buffer.from([5, 6])));
  await s.step("command: disconnect one socket", ["socket_disconnected", "room_left", "room_left"], () => admin.emit("_disconnect", "/", false, poll.id));
  await s.step(
    "command: disconnect the client of one socket",
    ["socket_disconnected", "socket_disconnected", "room_left", "room_left", "room_left"],
    () => admin.emit("_disconnect", "/", true, web.id),
  );

  let last;
  await s.step("a client connects through a proxy", ["room_joined", "socket_connected"], async () => {
    last = await s.client("last", "/", { extraHeaders: { "cf-connecting-ip": "198.51.100.9", "x-forwarded-for": "203.0.113.7" } });
  });
  await s.step("the client disconnects from the namespace", ["socket_disconnected", "room_left"], () => last.disconnect());
  await s.step("a client connects to lose its transport", ["room_joined", "socket_connected"], async () => {
    last = await s.client("lost");
  });
  await s.step("the transport closes", ["socket_disconnected", "room_left"], () => last.io.engine.transport.ws.terminate());
  await s.step("two clients connect and join a room", ["room_joined", "socket_connected", "room_joined", "room_joined", "socket_connected", "room_joined"], async () => {
    for (const name of ["one", "two"]) find(await s.client(name)).join("group");
  });
  await s.step("a client connects outside the room", ["room_joined", "socket_connected"], () => s.client("three"));
  await s.step(
    "command: disconnect the sockets of a room",
    ["socket_disconnected", "socket_disconnected", "room_left", "room_left", "room_left", "room_left"],
    () => admin.emit("_disconnect", "/", false, "group"),
  );
  await s.step(
    "command: disconnect without a filter",
    ["socket_disconnected", "socket_disconnected", "room_left", "room_left"],
    () => admin.emit("_disconnect", "/", false),
  );
  await s.step("a namespace is created and a client connects", ["room_joined", "socket_connected"], async () => {
    io.of("/late");
    await s.client("late", "/late");
  });
  await s.step("command: join in an unknown namespace", [], () => admin.emit("join", "/unknown", "red"));
  await s.step("statistics after disconnections", ["server_stats"], tick(s));
  await s.step("a polling client connects again", ["room_joined", "socket_connected"], () => s.client("again", "/", { transport: "polling" }));
  await s.step("a second admin connects with the session ID", ["room_joined", "CONNECT", "socket_connected", "config", "all_sockets"], () => {
    // From here on the traffic of the second admin is recorded and not that of the first.
    admin.io.engine.off("data");
    s.admin("admin2", { sessionId: sessionID(s) });
  });
  return s.finish();
}

// commands sends one command of each kind, in the forms the UI uses, against socket.
const commands = (admin, socket) => () => {
  admin.emit("join", "/", "green", socket.id);
  admin.emit("leave", "/", socket.id, socket.id);
  admin.emit("emit", "/", socket.id, "notice");
  admin.emit("_disconnect", "/", false, socket.id);
};

// A client connects before the admin, so that all_sockets lists it.
async function readOnly() {
  const s = new Scenario("development-read-only", { auth, mode: "development", readonly: true, serverId: "server-1" });
  await s.start();
  const web = await s.client("web");
  let admin;
  await s.step("admin connects with username and password", ["session", "room_joined", "CONNECT", "socket_connected", "config", "all_sockets"], () => {
    admin = s.admin("admin", credentials);
    admin.once("session", (id) => s.id(id, "0123456789abcdef"));
  });
  await s.step("commands have no effect", [], commands(admin, web));
  assert.deepEqual([...s.io.of("/").sockets.get(web.id).rooms], [web.id]);
  await s.step("statistics", ["server_stats"], tick(s));
  return s.finish();
}

async function production() {
  const s = new Scenario("production", { auth, mode: "production", serverId: "server-1" });
  await s.start();
  let admin, web;
  await s.step("admin connects with username and password", ["session", "CONNECT", "config"], () => {
    admin = s.admin("admin", credentials);
    admin.once("session", (id) => s.id(id, "0123456789abcdef"));
  });
  await s.step("statistics", ["server_stats"], tick(s));
  await s.step("a client connects, joins a room, sets data and emits", [], async () => {
    web = await s.client("web");
    const socket = s.io.of("/").sockets.get(web.id);
    socket.join("red");
    socket.data.user = "alice";
    socket.emit("hello");
    web.emit("hello");
  });
  await s.step("commands: join, emit to the room and leave", [], async () => {
    const { rooms } = s.io.of("/").sockets.get(web.id);
    const notice = new Promise((resolve) => web.once("notice", resolve));
    admin.emit("join", "/", "green", web.id);
    admin.emit("emit", "/", "green", "notice", "text");
    assert.equal(await notice, "text");
    assert.ok(rooms.has("green"));
    admin.emit("leave", "/", "green", web.id);
    await until("left", () => !rooms.has("green"));
  });
  await s.step("command: disconnect one socket", [], () => admin.emit("_disconnect", "/", false, web.id));
  assert.equal(web.connected, false);
  await s.step("statistics after a disconnection", ["server_stats"], tick(s));
  return s.finish();
}

async function productionReadOnly() {
  const s = new Scenario("production-read-only", { auth, mode: "production", readonly: true, serverId: "server-1" });
  await s.start();
  const web = await s.client("web");
  let admin;
  await s.step("admin connects with username and password", ["session", "CONNECT", "config"], () => {
    admin = s.admin("admin", credentials);
    admin.once("session", (id) => s.id(id, "0123456789abcdef"));
  });
  await s.step("commands have no effect", [], commands(admin, web));
  assert.equal(web.connected, true);
  return s.finish();
}

async function authentication() {
  const s = new Scenario("authentication", { auth, mode: "production", readonly: true, serverId: "server-1" });
  await s.start();
  for (const [title, handshake] of [
    ["wrong password", { username, password: "wrong" }],
    ["wrong username", { username: "root", password }],
    ["no credentials", {}],
    ["unknown session ID", { sessionId: "ffffffffffffffff" }],
    ["no stored session ID, as the UI sends after its first load", { sessionId: null }],
  ]) {
    await s.step(title, ["CONNECT_ERROR"], () => s.admin(title, handshake));
  }
  await s.step("the right credentials after the failures", ["session", "CONNECT", "config"], () => {
    s.admin("admin", credentials).once("session", (id) => s.id(id, "0123456789abcdef"));
  });
  return s.finish();
}

// The defaults of the instrumentation without authentication.
async function noAuthentication() {
  const s = new Scenario("no-authentication", { auth: false, namespaceName: "/custom" });
  await s.start();
  await s.step("admin connects without credentials", ["room_joined", "CONNECT", "socket_connected", "config", "all_sockets"], () =>
    s.admin("admin", undefined, "/custom"),
  );
  await s.step("statistics", ["server_stats"], tick(s));
  return s.finish();
}

const sessionID = (s) => s.steps.flatMap((step) => step.received).find(({ data }) => data?.[0] === "session").data[1];

const scenarios = {
  development,
  "development-read-only": readOnly,
  production,
  "production-read-only": productionReadOnly,
  authentication,
  "no-authentication": noAuthentication,
};

const directory = path.dirname(fileURLToPath(import.meta.url));
const write = process.argv.includes("--write");
for (const [name, run] of Object.entries(scenarios)) {
  now = RealDate.UTC(2026, 0, 1);
  delete process.env.NODE_ENV; // selects the default mode
  const text = await run();
  const file = path.join(directory, `${name}.json`);
  if (write) fs.writeFileSync(file, text);
  else assert.equal(text, fs.readFileSync(file, "utf8"), `${name}.json differs`);
  console.log(`${write ? "wrote" : "matches"} ${name}.json`);
}
