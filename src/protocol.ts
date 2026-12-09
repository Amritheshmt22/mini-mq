/**
 * Protocol: newline-delimited JSON over TCP.
 *
 * Every request is one JSON object on one line. Every response is one
 * JSON object on one line: { ok: true, data: ... } on success or
 * { ok: false, error: "..." } on failure. Keeping it line-based means
 * you can talk to the broker with nothing but netcat or telnet.
 *
 * Commands:
 *   { cmd: "create",  topic, partitions? }      -> data: { topic, partitions }
 *   { cmd: "pub",     topic, key?, value }      -> data: { partition, offset }
 *   { cmd: "poll",    group, topic, max? }      -> data: { messages: [...] }
 *   { cmd: "commit",  group, topic, partition, offset } -> data: { committed: true }
 *   { cmd: "topics" }                           -> data: { topics: [...] }
 *   { cmd: "offsets", group, topic }            -> data: { offsets: [...] }
 */
import { Broker } from "./broker.ts";

export interface Request {
  cmd: string;
  topic?: string;
  partitions?: number;
  key?: string | null;
  value?: string;
  group?: string;
  max?: number;
  partition?: number;
  offset?: number;
}

export interface Response {
  ok: boolean;
  data?: unknown;
  error?: string;
}

export function handle(broker: Broker, line: string): Response {
  let req: Request;
  try {
    req = JSON.parse(line) as Request;
  } catch {
    return { ok: false, error: "invalid JSON" };
  }
  try {
    switch (req.cmd) {
      case "create": {
        broker.createTopic(need(req.topic, "topic"), req.partitions ?? 3);
        return { ok: true, data: { topic: req.topic, partitions: req.partitions ?? 3 } };
      }
      case "pub":
        return {
          ok: true,
          data: broker.publish(need(req.topic, "topic"), req.key ?? null, need(req.value, "value")),
        };
      case "poll":
        return {
          ok: true,
          data: { messages: broker.poll(need(req.group, "group"), need(req.topic, "topic"), req.max ?? 10) },
        };
      case "commit":
        broker.commit(
          need(req.group, "group"),
          need(req.topic, "topic"),
          needNum(req.partition, "partition"),
          needNum(req.offset, "offset")
        );
        return { ok: true, data: { committed: true } };
      case "topics":
        return { ok: true, data: { topics: broker.listTopics() } };
      case "offsets":
        return { ok: true, data: { offsets: broker.committed(need(req.group, "group"), need(req.topic, "topic")) } };
      default:
        return { ok: false, error: `unknown command: ${String(req.cmd)}` };
    }
  } catch (err) {
    return { ok: false, error: (err as Error).message };
  }
}

function need<T>(v: T | undefined, name: string): T {
  if (v === undefined || v === null) throw new Error(`missing field: ${name}`);
  return v;
}

function needNum(v: number | undefined, name: string): number {
  if (typeof v !== "number") throw new Error(`missing field: ${name}`);
  return v;
}
