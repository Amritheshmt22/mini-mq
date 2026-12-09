import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { MqServer } from "../src/server.ts";
import { MqClient } from "../src/client.ts";
import { handle } from "../src/protocol.ts";
import { Broker } from "../src/broker.ts";

let server: MqServer;
let port: number;

before(async () => {
  server = new MqServer();
  port = await server.listen(0);
});

after(async () => {
  await server.close();
});

test("protocol rejects invalid JSON and unknown commands", () => {
  const b = new Broker();
  assert.equal(handle(b, "not json").ok, false);
  assert.equal(handle(b, JSON.stringify({ cmd: "nope" })).ok, false);
  assert.equal(handle(b, JSON.stringify({ cmd: "pub", topic: "t" })).ok, false, "missing value");
});

test("end to end over TCP: create, publish, consume, offsets committed", async () => {
  const c = new MqClient();
  await c.connect(port);
  await c.createTopic("chat", 2);
  assert.deepEqual(await c.topics(), ["chat"]);
  await c.publish("chat", "hello", "u1");
  await c.publish("chat", "world", "u2");
  await c.publish("chat", "again", "u1");

  const g1 = new MqClient();
  await g1.connect(port);
  const msgs = await g1.consume("app", "chat", 100);
  assert.equal(msgs.length, 3);
  assert.deepEqual(msgs.map((m) => m.value).sort(), ["again", "hello", "world"]);

  const replay = await g1.consume("app", "chat", 100);
  assert.equal(replay.length, 0, "committed offsets are not re-read");

  const g2 = new MqClient();
  await g2.connect(port);
  assert.equal((await g2.consume("other-app", "chat", 100)).length, 3, "a new group reads from the start");

  c.close();
  g1.close();
  g2.close();
});

test("client surfaces broker errors", async () => {
  const c = new MqClient();
  await c.connect(port);
  await assert.rejects(() => c.publish("missing-topic", "x"));
  c.close();
});
