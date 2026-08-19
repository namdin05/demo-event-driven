import amqp from 'amqplib';

const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://localhost:5672';
const EXCHANGE_NAME = process.env.EXCHANGE_NAME ?? 'order.events';
const DEAD_LETTER_EXCHANGE = process.env.DEAD_LETTER_EXCHANGE ?? 'order.events.dlx';
const WORKER_NAME = process.env.WORKER_NAME ?? 'order-worker';
const QUEUE_NAME = process.env.QUEUE_NAME ?? `order.${WORKER_NAME}`;
const PROCESSING_DELAY_MS = Number(process.env.PROCESSING_DELAY_MS ?? 1000);
const SIMULATE_FAILURE = process.env.SIMULATE_FAILURE === 'true';

function log(message, details = {}) {
  console.log(JSON.stringify({
    timestamp: new Date().toISOString(),
    service: WORKER_NAME,
    message,
    ...details,
  }));
}

function sleep(milliseconds) {
  return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

const connection = await amqp.connect(RABBITMQ_URL);
const channel = await connection.createChannel();

await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });
await channel.assertExchange(DEAD_LETTER_EXCHANGE, 'direct', { durable: true });

const deadLetterQueue = `${QUEUE_NAME}.dlq`;
await channel.assertQueue(deadLetterQueue, { durable: true });
await channel.bindQueue(deadLetterQueue, DEAD_LETTER_EXCHANGE, QUEUE_NAME);

await channel.assertQueue(QUEUE_NAME, {
  durable: true,
  arguments: {
    'x-dead-letter-exchange': DEAD_LETTER_EXCHANGE,
    'x-dead-letter-routing-key': QUEUE_NAME,
  },
});
await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, '');
await channel.prefetch(1);

log('Waiting for OrderCreated events', {
  queue: QUEUE_NAME,
  processingDelayMs: PROCESSING_DELAY_MS,
  simulateFailure: SIMULATE_FAILURE,
});

await channel.consume(QUEUE_NAME, async (message) => {
  if (!message) return;

  let event;
  try {
    event = JSON.parse(message.content.toString());
    log('Received event', {
      eventId: event.eventId,
      eventType: event.eventType,
      orderId: event.data?.id,
    });

    await sleep(PROCESSING_DELAY_MS);

    if (SIMULATE_FAILURE) {
      throw new Error('Simulated worker failure for the Lab06 demo');
    }

    log('Processed event successfully', {
      eventId: event.eventId,
      orderId: event.data?.id,
      processingDelayMs: PROCESSING_DELAY_MS,
    });
    channel.ack(message);
  } catch (error) {
    log('Event processing failed; message sent to DLQ', {
      eventId: event?.eventId ?? message.properties.messageId,
      orderId: event?.data?.id,
      error: error.message,
      deadLetterQueue,
    });
    channel.nack(message, false, false);
  }
}, { noAck: false });

async function shutdown(signal) {
  log('Shutting down', { signal });
  await channel.close();
  await connection.close();
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
