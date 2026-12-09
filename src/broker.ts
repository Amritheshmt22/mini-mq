/**
 * Broker: the in-memory core of mini-mq.
 *
 * A topic is split into N partitions. Each partition is an ordered,
 * append-only log. Producers publish a key and a value; the key is
 * hashed to pick a partition (a null key round-robins), so all
 * messages with the same key stay in order on one partition.
 *
 * Consumers read through a *consumer group*. A group keeps one
 * committed offset per partition: every group sees every message,
 * and members of the same group share the work. Offsets only move
 * when the consumer commits them, so an uncommitted message can be
 * read again after a crash - at-least-once delivery.
 */
import { PartitionLog } from "./log.ts";
import type { Record } from "./log.ts";

export interface Message extends Record {
  topic: string;
  partition: number;
}

export class Broker {
  private topics = new Map<string, PartitionLog[]>();
  private rr = new Map<string, number>();
  // group -> topic -> partition -> committed offset
  private offsets = new Map<string, Map<string, number[]>>();

  private dataDir?: string;

  constructor(dataDir?: string) {
    this.dataDir = dataDir;
  }

  createTopic(name: string, partitions = 3): void {
    if (this.topics.has(name)) throw new Error(`topic already exists: ${name}`);
    if (partitions < 1) throw new Error("partitions must be >= 1");
    const logs: PartitionLog[] = [];
    for (let p = 0; p < partitions; p++) logs.push(new PartitionLog(name, p, this.dataDir));
    this.topics.set(name, logs);
    this.rr.set(name, 0);
  }

  listTopics(): string[] {
    return [...this.topics.keys()];
  }

  private logs(topic: string): PartitionLog[] {
    const t = this.topics.get(topic);
    if (!t) throw new Error(`unknown topic: ${topic}`);
    return t;
  }

  /** Publish a message; returns the partition and offset assigned. */
  publish(topic: string, key: string | null, value: string): { partition: number; offset: number } {
    const logs = this.logs(topic);
    let partition: number;
    if (key === null) {
      partition = this.rr.get(topic) as number;
      this.rr.set(topic, (partition + 1) % logs.length);
    } else {
      partition = Math.abs(hash(key)) % logs.length;
    }
    return { partition, offset: logs[partition].append(key, value) };
  }

  /** Read messages for a group from its committed offsets, without committing. */
  poll(group: string, topic: string, max = 10): Message[] {
    const logs = this.logs(topic);
    const out: Message[] = [];
    const committed = this.groupOffsets(group, topic);
    for (let p = 0; p < logs.length && out.length < max; p++) {
      for (const rec of logs[p].read(committed[p], max - out.length)) {
        out.push({ topic, partition: p, ...rec });
      }
    }
    return out;
  }

  /** Commit the next offset a group will read from on one partition. */
  commit(group: string, topic: string, partition: number, offset: number): void {
    const logs = this.logs(topic);
    if (partition < 0 || partition >= logs.length) throw new Error(`bad partition: ${partition}`);
    if (offset < 0 || offset > logs[partition].nextOffset) throw new Error(`bad offset: ${offset}`);
    this.groupOffsets(group, topic)[partition] = offset;
  }

  /** Committed offsets for one group on one topic (initialised to 0). */
  committed(group: string, topic: string): number[] {
    return [...this.groupOffsets(group, topic)];
  }

  private groupOffsets(group: string, topic: string): number[] {
    const logs = this.logs(topic);
    let g = this.offsets.get(group);
    if (!g) {
      g = new Map();
      this.offsets.set(group, g);
    }
    let arr = g.get(topic);
    if (!arr) {
      arr = new Array(logs.length).fill(0);
      g.set(topic, arr);
    }
    return arr;
  }
}

/** djb2 string hash - small, fast, deterministic across runs. */
export function hash(s: string): number {
  let h = 5381;
  for (let i = 0; i < s.length; i++) h = ((h << 5) + h + s.charCodeAt(i)) | 0;
  return h;
}
