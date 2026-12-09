/**
 * Demo: a full end-to-end run.
 * Starts a broker, creates an "orders" topic with 3 partitions,
 * publishes 9 order events from two producers, then two consumer
 * groups read them: "billing" and "analytics" each see every
 * message, and committed offsets are shown at the end.
 */
import { MqServer } from "./server.ts";
import { MqClient } from "./client.ts";

async function main(): Promise<void> {
  const server = new MqServer();
  const port = await server.listen(0);
  console.log(`mini-mq broker listening on 127.0.0.1:${port}\n`);

  const producer = new MqClient();
  await producer.connect(port);
  await producer.createTopic("orders", 3);

  console.log("Publishing 9 order events (keyed by customer id):");
  for (let i = 1; i <= 9; i++) {
    const customer = `cust-${(i % 3) + 1}`;
    const { partition, offset } = await producer.publish("orders", `order-${i}: $${(i * 17) % 90 + 10}`, customer);
    console.log(`  ${customer} -> partition ${partition}, offset ${offset}`);
  }

  for (const group of ["billing", "analytics"]) {
    const consumer = new MqClient();
    await consumer.connect(port);
    const messages = await consumer.consume(group, "orders", 100);
    console.log(`\nConsumer group "${group}" received ${messages.length} messages:`);
    for (const m of messages) console.log(`  [p${m.partition}#${m.offset}] ${m.key}: ${m.value}`);
    consumer.close();
  }

  // A second poll by "billing" returns nothing: offsets are committed.
  const again = new MqClient();
  await again.connect(port);
  const replay = await again.consume("billing", "orders", 100);
  console.log(`\nRe-poll by "billing" after commit: ${replay.length} messages (offsets are committed)`);
  again.close();

  producer.close();
  await server.close();
  console.log("\nDone.");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
