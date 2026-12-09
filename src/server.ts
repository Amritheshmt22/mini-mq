/**
 * Server: a TCP front end for the broker.
 * Each connection is buffered, split into lines, and every complete
 * line is dispatched through the protocol handler. Half-received
 * lines wait in the buffer for the rest to arrive.
 */
import { createServer, Server, Socket } from "node:net";
import { Broker } from "./broker.ts";
import { handle } from "./protocol.ts";

export class MqServer {
  private server: Server;
  readonly broker: Broker;

  constructor(dataDir?: string) {
    this.broker = new Broker(dataDir);
    this.server = createServer((socket) => this.onConnection(socket));
  }

  private onConnection(socket: Socket): void {
    let buffer = "";
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => {
      buffer += chunk;
      let idx: number;
      while ((idx = buffer.indexOf("\n")) !== -1) {
        const line = buffer.slice(0, idx).trim();
        buffer = buffer.slice(idx + 1);
        if (line.length === 0) continue;
        const res = handle(this.broker, line);
        socket.write(JSON.stringify(res) + "\n");
      }
    });
  }

  listen(port: number, host = "127.0.0.1"): Promise<number> {
    return new Promise((resolve) => {
      this.server.listen(port, host, () => {
        const addr = this.server.address();
        resolve(typeof addr === "object" && addr !== null ? addr.port : port);
      });
    });
  }

  close(): Promise<void> {
    return new Promise((resolve) => this.server.close(() => resolve()));
  }
}
