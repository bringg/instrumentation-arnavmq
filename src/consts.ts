export const CONNECTION_ATTRIBUTES = Symbol('opentelemetry.arnavmq.connection.attributes');
export const MESSAGE_STORED_SPAN = Symbol('opentelemetry.arnavmq.message.stored-span');
export const MESSAGE_RPC_REPLY_STORED_SPAN = Symbol('opentelemetry.arnavmq.message.rpc-reply-stored-span');
export const MESSAGE_PUBLISH_SPAN = Symbol('opentelemetry.arnavmq.message.publish-stored-span');
export const AMQP = 'AMQP';

/**
 * Used in the span name instead of the generated destination of the rpc reply queue,
 * since dynamic destinations should not be included in span names.
 */
export const RPC_REPLY_DESTINATION_NAME = '(rpc reply)';

/**
 * RabbitMQ's Direct Reply-to pseudo-queue. The requester sends it as `replyTo`, and the broker
 * rewrites it to `amq.rabbitmq.reply-to.<suffix>` for the responder. arnavmq >= 1.0 uses it for RPC.
 */
export const DIRECT_REPLY_TO = 'amq.rabbitmq.reply-to';

/**
 * Custom span attribute: whether an RPC uses Direct Reply-to rather than a named reply queue.
 */
export const DIRECT_REPLY_TO_ATTRIBUTE = 'messaging.rabbitmq.message.direct_reply_to';

/**
 * Used for the exchange name span attribute (messaging.destination.name) when sending to the default exchange.
 * Will always use this on RPC responses, which always publish to the default exchange to the reply queue.
 * Note: The specification require it to be an empty string, but it is clearer this way.
 */
export const DEFAULT_EXCHANGE_NAME = '(default exchange)';
