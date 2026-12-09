import { test } from "node:test";
import assert from "node:assert/strict";
import { Broker, hash } from "../src/broker.ts";

test("same key always lands on the same partition", () => {
  const b = new Broker();
  b.createTopic("orders", 4);
  const first = b.publish("orders", "cust-7", "a").partition;
  for (let i = 0; i < 20; i++) {
    assert.equal(b.publish("orders", "cust-7", `m${i}`).partition, first);
  }
});

test("null keys round-robin across partitions", () => {
  const b = new Broker();
  b.createTopic("events", 3);
  const parts = [0, 1, 2, 3, 4, 5].map(() => b.publish("events", null, "x").partition);
  assert.deepEqual(parts, [0, 1, 2, 0, 1, 2]);
});

test("each consumer group sees every message", () => {
  const b = new Broker();
  b.createTopic("t", 2);
  b.publish("t", null, "m1");
  b.publish("t", null, "m2");
  assert.equal(b.poll("g1", "t").length, 2);
  assert.equal(b.poll("g2", "t").length, 2);
});

test("poll does not advance offsets; commit does", () => {
  const b = new Broker();
  b.createTopic("t", 1);
  b.publish("t", null, "m1");
  b.publish("t", null, "m2");
  assert.equal(b.poll("g", "t").length, 2);
  assert.equal(b.poll("g", "t").length, 2, "uncommitted offsets stay put");
  b.commit("g", "t", 0, 1);
  const rest = b.poll("g", "t");
  assert.equal(rest.length, 1);
  assert.equal(rest[0].value, "m2");
  b.commit("g", "t", 0, 2);
  assert.equal(b.poll("g", "t").length, 0);
});

test("unknown topic and bad commit are rejected", () => {
  const b = new Broker();
  assert.throws(() => b.publish("nope", null, "x"));
  b.createTopic("t", 1);
  assert.throws(() => b.commit("g", "t", 0, 99));
  assert.throws(() => b.createTopic("t", 1));
});

test("hash is deterministic", () => {
  assert.equal(hash("cust-1"), hash("cust-1"));
  assert.notEqual(hash("a"), hash("b"));
});
