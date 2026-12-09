/**
 * PartitionLog: an append-only log for one partition of a topic.
 * Every record gets a monotonically increasing offset, starting at 0.
 * Records are persisted as newline-delimited JSON so the broker can
 * reload its state after a restart.
 */
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

export interface Record {
  offset: number;
  key: string | null;
  value: string;
  ts: number;
}

export class PartitionLog {
  readonly topic: string;
  readonly partition: number;
  private records: Record[] = [];
  private file: string | null;

  constructor(topic: string, partition: number, dataDir?: string) {
    this.topic = topic;
    this.partition = partition;
    this.file = dataDir ? join(dataDir, `${topic}-${partition}.log`) : null;
    if (this.file) {
      mkdirSync(dataDir as string, { recursive: true });
      if (existsSync(this.file)) {
        const lines = readFileSync(this.file, "utf8").split("\n").filter((l) => l.length > 0);
        for (const line of lines) this.records.push(JSON.parse(line) as Record);
      } else {
        writeFileSync(this.file, "");
      }
    }
  }

  /** Append a value and return the offset it was assigned. */
  append(key: string | null, value: string): number {
    const rec: Record = { offset: this.records.length, key, value, ts: Date.now() };
    this.records.push(rec);
    if (this.file) appendFileSync(this.file, JSON.stringify(rec) + "\n");
    return rec.offset;
  }

  /** Read up to `max` records starting at `offset` (inclusive). */
  read(offset: number, max: number): Record[] {
    if (offset < 0) offset = 0;
    return this.records.slice(offset, offset + max);
  }

  /** The offset the next appended record will get. */
  get nextOffset(): number {
    return this.records.length;
  }

  get size(): number {
    return this.records.length;
  }
}
