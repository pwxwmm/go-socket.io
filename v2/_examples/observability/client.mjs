// Drives the server with the official socket.io-client 4.x and fails on any difference
// from the expected behaviour. Run: node client.mjs [url]
import assert from "node:assert/strict";
import { io } from "socket.io-client";

const url = process.argv[2] ?? "http://127.0.0.1:8080";
const once = (emitter, name) => new Promise((resolve) => emitter.once(name, (...args) => resolve(args)));
const withTimeout = setTimeout(() => { throw new Error("the scenario did not finish"); }, 15000);

const open = async (options) => {
  const socket = io(url + "/chat", { forceNew: true, reconnection: false, ...options });
  const [first] = await Promise.race([
    once(socket, "connect").then(() => ["connect"]),
    once(socket, "connect_error").then(([e]) => ["error: " + e.message]),
  ]);
  return { socket, first };
};

const rejected = await open({});
assert.equal(rejected.first, "error: a name is required");
rejected.socket.close();

for (const transports of [["polling", "websocket"], ["websocket"], ["polling"]]) {
  const alice = await open({ auth: { name: "alice" }, transports });
  const bob = await open({ auth: { name: "bob" }, transports });
  assert.equal(alice.first, "connect");
  assert.equal(bob.first, "connect");
  if (transports.length === 2 && alice.socket.io.engine.transport.name !== "websocket") {
    await once(alice.socket.io.engine, "upgrade");
  }
  alice.socket.on("confirm", (text, ack) => ack(null, text.length > 0));

  const received = once(bob.socket, "message");
  const [err, receipt] = await new Promise((resolve) =>
    alice.socket.emit("message", { from: "alice", text: "hello" }, (...args) => resolve(args)));
  assert.equal(err, null);
  assert.deepEqual(receipt, { recipients: 1 });
  assert.deepEqual(await received, [{ from: "alice", text: "hello" }]);

  const [failure] = await new Promise((resolve) =>
    alice.socket.emit("message", { from: "alice", text: " " }, (...args) => resolve(args)));
  assert.equal(failure.code, "internal_error");

  const [, size] = await new Promise((resolve) =>
    alice.socket.emit("upload", "a.bin", Buffer.from([1, 2, 3]), (...args) => resolve(args)));
  assert.equal(size, 3);

  alice.socket.disconnect();
  bob.socket.disconnect();
  console.log("ok:", transports.join(" -> "));
}
clearTimeout(withTimeout);
