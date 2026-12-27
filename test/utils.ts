import { randomUUID } from 'crypto';
import { Attributes, SpanStatusCode } from '@opentelemetry/api';
import type * as arnavmq from 'arnavmq';

import { TestableSpan } from './setup_test_instrumentation';
import { DEFAULT_EXCHANGE_NAME } from '../src/consts';

/**
 * arnavmq 1.0 made RPC use RabbitMQ Direct Reply-to, where earlier versions use named reply queues.
 * The instrumentation reports which one it saw, so what RPC spans must say depends on the installed major.
 */
// eslint-disable-next-line @typescript-eslint/no-require-imports
const installedArnavmqMajor = Number(String(require('arnavmq/package.json').version).split('.')[0]);
export const ARNAVMQ_USES_DIRECT_REPLY_TO = installedArnavmqMajor >= 1;

export async function produceMessage(queue: string, arnavmq: arnavmq.Arnavmq, rpc: boolean) {
  let resolveReceivedPromise: (value: unknown) => void;
  const receivedPromise = new Promise((resolve) => {
    resolveReceivedPromise = resolve;
  });

  await arnavmq.consume(queue, (msg: unknown) => {
    resolveReceivedPromise(msg);
    return 'result!';
  });

  const produceOptions: { messageId: string; rpc?: true } = { messageId: randomUUID() };
  if (rpc) {
    produceOptions.rpc = true;
  }

  const response = await arnavmq.produce(queue, 'test message', produceOptions);
  const received = await receivedPromise;

  expect(received).to.equal('test message');
  if (rpc) {
    expect(response).to.equal('result!');
  }

  return produceOptions;
}

export async function produceRpcAndRetryTwice(queue: string, arnavmq: arnavmq.Arnavmq) {
  let attempt = 0;
  const expectedAttempts = 3;
  let resolveReceivedPromise: (value: unknown) => void;
  const receivedPromise = new Promise((resolve) => {
    resolveReceivedPromise = resolve;
  });
  await arnavmq.consume(queue, (msg: unknown) => {
    attempt += 1;

    if (attempt === expectedAttempts) {
      resolveReceivedPromise(msg);
      return attempt;
    }
    throw new Error(`Test reject ${attempt}`);
  });
  const produceOptions = { rpc: true, messageId: randomUUID() };

  const response = await arnavmq.produce(queue, 'test message', produceOptions);
  const received = await receivedPromise;

  expect(response).to.equal(expectedAttempts);
  expect(received).to.equal('test message');

  return produceOptions;
}

export function assertSpanAttributes(
  span: TestableSpan,
  queue: string,
  operation: 'create' | 'publish' | 'receive',
  messageProperties: Partial<arnavmq.ProducerHooks.ProduceSettings>,
  options: Partial<{
    name: string;
    parent: string;
    error: string;
    bodySize: number;
    correlationId: string;
    temporary: boolean;
    /** Pass for RPC publish and reply spans: the expected `messaging.rabbitmq.message.direct_reply_to`. */
    directReplyTo: boolean;
  }>,
) {
  expect(queue).not.to.be.empty;

  const expectedAttributes: Attributes = {
    'network.protocol.version': '0.9.1',
    'network.protocol.name': 'AMQP',
    'server.address': 'localhost',
    'server.port': 5672,
    'messaging.system': 'rabbitmq',
    'messaging.destination.name': DEFAULT_EXCHANGE_NAME,
    'messaging.rabbitmq.destination.routing_key': queue,
    'messaging.operation': operation,
    'messaging.rabbitmq.message.rpc': !!messageProperties.rpc,
  };

  if (messageProperties.messageId) {
    expectedAttributes['messaging.message.id'] = messageProperties.messageId;
  }

  if ('bodySize' in options) {
    expect(options.bodySize).to.be.greaterThan(0);
    expectedAttributes['messaging.message.body.size'] = options.bodySize;
  }
  if ('correlationId' in options) {
    expect(options.correlationId).to.be.a('string').and.not.be.empty;
    expectedAttributes['messaging.message.conversation_id'] = options.correlationId;
  }
  if ('temporary' in options) {
    expectedAttributes['messaging.destination.temporary'] = options.temporary;
  }
  if ('directReplyTo' in options) {
    expectedAttributes['messaging.rabbitmq.message.direct_reply_to'] = options.directReplyTo;
  }
  if ('name' in options) {
    expect(span.name).to.equal(options.name);
  }
  if ('parent' in options) {
    expect(span.parentSpanContext.spanId).to.equal(options.parent);
  }
  if ('error' in options) {
    expect(span.status.code).to.equal(SpanStatusCode.ERROR);
    expect(span.status.message).to.include(options.error);
    expect(span.events).to.have.lengthOf(1);
    expect(span.events[0].attributes['exception.message']).to.equal(options.error);
  } else {
    expect(span.status.code).not.to.equal(SpanStatusCode.ERROR);
  }

  expect(span.ended).to.be.true;
  expect(span.attributes).to.deep.equal(expectedAttributes);
}
