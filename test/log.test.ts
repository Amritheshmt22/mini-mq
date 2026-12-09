import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PartitionLog } from "../src/log.ts";

test("append assigns increasing offsets", () => {
  const log = new PartitionLog("t", 0);
  assert.equal(log.append(null, "a"), 0);
  assert.equal(log.append(null, "b"), 1);
  assert.equal(log.append("k", "c"), 2);
  assert.equal(log.nextOffset, 3);
});

test("read slices from an offset", () => {
  const log = new PartitionLog("t", 0);
  for (let i = 0; i < 5; i++) log.append(null, `v${i}`);
  assert.deepEqual(log.read(2, 2).map((r) => r.value), ["v2", "v3"]);
  assert.deepEqual(log.read(4, 10).map((r) => r.value), ["v4"]);
  assert.deepEqual(log.read(5, 10), []);
});

test("persists to disk and reloads", () => {
  const dir = mkdtempSync(join(tmpdir(), "minimq-"));
  const log = new PartitionLog("orders", 1, dir);
  log.append("k1", "first");
  log.append("k2", "second");
  const reloaded = new PartitionLog("orders", 1, dir);
  assert.equal(reloaded.nextOffset, 2);
  assert.deepEqual(reloaded.read(0, 10).map((r) => [r.key, r.value]), [["k1", "first"], ["k2", "second"]]);
});
