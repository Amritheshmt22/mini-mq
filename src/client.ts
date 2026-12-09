/**
 * Client: a small promise-based client library for mini-mq.
 * One TCP connection, one outstanding request at a time (requests
 * are queued internally), responses matched by arrival order.
 */
import { connect, Socket } from "node:net";
import type { Message } from "./broker.ts";
import type { Response } from "./protocol.ts";

export class MqClient {
  private socket: Socket | null = null;
  private buffer = "";
  private queue: Array<(res: Response) => void> = [];
  private waiters: Array<(line: string) => void> = [];

  connect(port: number, host = "127.0.0.1"): Promise<void> {
    return new Promise((resolve, reject) => {
      this.socket = connect(port, host, () => resolve());
      this.socket.setEncoding("utf8");
      this.socket.on("data", (chunk: string) => this.onData(chunk));
      this.socket.on("error", reject);
    });
  }

  private onData(chunk: string): void {
    this.buffer += chunk;
    let idx: number;
    while ((idx = this.buffer.indexOf("\n")) !== -1) {
      const line = this.buffer.slice(0, idx);
      this.buffer = this.buffer.slice(idx + 1);
      const waiter = this.waiters.shift();
      if (waiter) waiter(line);
    }
  }

  private call(body: object): Promise<Response> {
    return new Promise((resolve, reject) => {
      if (!this.socket) return reject(new Error("not connected"));
      this.waiters.push((line) => resolve(JSON.parse(line) as Response));
      this.socket.write(JSON.stringify(body) + "\n");
    });
  }

  async createTopic(topic: string, partitions = 3): Promise<void> {
    const res = await this.call({ cmd: "create", topic, partitions });
    if (!res.ok) throw new Error(res.error);
  }

  async publish(topic: string, value: string, key: string | null = null): Promise<{ partition: number; offset: number }> {
    const res = await this.call({ cmd: "pub", topic, key, value });
    if (!res.ok) throw new Error(res.error);
    return res.data as { partition: number; offset: number };
  }

  /** Poll one batch and commit past it - simple at-least-once consumption. */
  async consume(group: string, topic: string, max = 10): Promise<Message[]> {
    const res = await this.call({ cmd: "poll", group, topic, max });
    if (!res.ok) throw new Error(res.error);
    const messages = (res.data as { messages: Message[] }).messages;
    for (const m of messages) {
      const c = await this.call({ cmd: "commit", group, topic, partition: m.partition, offset: m.offset + 1 });
      if (!c.ok) throw new Error(c.error);
    }
    return messages;
  }

  async topics(): Promise<string[]> {
    const res = await this.call({ cmd: "topics" });
    if (!res.ok) throw new Error(res.error);
    return (res.data as { topics: string[] }).topics;
  }

  close(): void {
    this.socket?.end();
  }
}
