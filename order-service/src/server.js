import crypto from 'node:crypto';
import { once } from 'node:events';
import { performance } from 'node:perf_hooks';
import amqp from 'amqplib';
import express from 'express';

const PORT = Number(process.env.PORT ?? 3000);
const RABBITMQ_URL = process.env.RABBITMQ_URL ?? 'amqp://localhost:5672';
const EXCHANGE_NAME = process.env.EXCHANGE_NAME ?? 'order.events';

const app = express();
const orders = new Map();
let connection;
let channel;

app.use(express.json());

function log(message, details = {}) {
  console.log(JSON.stringify({
    timestamp: new Date().toISOString(),
    service: 'order-service',
    message,
    ...details,
  }));
}

async function connectToBroker() {
  connection = await amqp.connect(RABBITMQ_URL);
  connection.on('error', (error) => log('RabbitMQ connection error', { error: error.message }));
  connection.on('close', () => log('RabbitMQ connection closed'));

  channel = await connection.createChannel();
  await channel.assertExchange(EXCHANGE_NAME, 'fanout', { durable: true });
  log('Connected to RabbitMQ', { exchange: EXCHANGE_NAME, exchangeType: 'fanout' });
}

function validateOrder(body) {
  if (!body.customerId || typeof body.customerId !== 'string') {
    return 'customerId must be a non-empty string';
  }

  if (!Array.isArray(body.items) || body.items.length === 0) {
    return 'items must be a non-empty array';
  }

  const invalidItem = body.items.some((item) => (
    !item.productId
    || !Number.isInteger(item.quantity)
    || item.quantity <= 0
    || typeof item.unitPrice !== 'number'
    || item.unitPrice < 0
  ));

  return invalidItem
    ? 'each item needs productId, positive integer quantity, and non-negative unitPrice'
    : null;
}

app.get('/health', (_request, response) => {
  response.json({ status: 'UP', brokerConnected: Boolean(channel) });
});

app.get('/orders', (_request, response) => {
  response.json({ data: [...orders.values()] });
});

app.post('/orders', async (request, response) => {
  const startedAt = performance.now();
  const validationError = validateOrder(request.body);

  if (validationError) {
    return response.status(400).json({ error: validationError });
  }

  if (!channel) {
    return response.status(503).json({ error: 'Message broker is not ready' });
  }

  const createdAt = new Date().toISOString();
  const order = {
    id: crypto.randomUUID(),
    customerId: request.body.customerId,
    items: request.body.items,
    totalAmount: request.body.items.reduce(
      (total, item) => total + item.quantity * item.unitPrice,
      0,
    ),
    status: 'CREATED',
    createdAt,
  };

  const event = {
    eventId: crypto.randomUUID(),
    eventType: 'OrderCreated',
    eventVersion: 1,
    occurredAt: createdAt,
    data: order,
  };

  try {
    orders.set(order.id, order);

    const writable = channel.publish(
      EXCHANGE_NAME,
      '',
      Buffer.from(JSON.stringify(event)),
      {
        contentType: 'application/json',
        deliveryMode: 2,
        messageId: event.eventId,
        timestamp: Date.now(),
        type: event.eventType,
      },
    );

    if (!writable) {
      await once(channel, 'drain');
    }

    const responseTimeMs = Number((performance.now() - startedAt).toFixed(2));
    log('Order created and event published', {
      orderId: order.id,
      eventId: event.eventId,
      responseTimeMs,
    });

    return response.status(201).json({
      message: 'Order created; follow-up processing runs asynchronously',
      order,
      publishedEvent: {
        eventId: event.eventId,
        eventType: event.eventType,
      },
      responseTimeMs,
    });
  } catch (error) {
    orders.delete(order.id);
    log('Could not publish OrderCreated', { orderId: order.id, error: error.message });
    return response.status(503).json({ error: 'Could not accept the order at this time' });
  }
});

async function shutdown(signal) {
  log('Shutting down', { signal });
  await channel?.close();
  await connection?.close();
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

try {
  await connectToBroker();
  app.listen(PORT, () => log('HTTP server started', { port: PORT }));
} catch (error) {
  log('Startup failed', { error: error.message });
  process.exit(1);
}
