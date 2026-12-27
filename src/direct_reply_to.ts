import { DIRECT_REPLY_TO } from './consts';

const DIRECT_REPLY_TO_PREFIX = `${DIRECT_REPLY_TO}.`;

/**
 * Whether `replyTo` names RabbitMQ Direct Reply-to: as the requester sends it, or as the broker
 * rewrites it for the responder.
 */
export function isDirectReplyTo(replyTo: string | undefined): boolean {
  return !!replyTo && (replyTo === DIRECT_REPLY_TO || replyTo.startsWith(DIRECT_REPLY_TO_PREFIX));
}
