import { isDirectReplyTo } from '../src/direct_reply_to';

describe('isDirectReplyTo', () => {
  it('is true for the pseudo-queue name and the name the broker rewrites it to', () => {
    expect(isDirectReplyTo('amq.rabbitmq.reply-to')).to.equal(true);
    expect(isDirectReplyTo('amq.rabbitmq.reply-to.g1h2AA5yZXBseUAyNzY2.abc==')).to.equal(true);
  });

  it('is false for a named reply queue, a missing replyTo, and a near-miss name', () => {
    expect(isDirectReplyTo('some-queue:host:1:res')).to.equal(false);
    expect(isDirectReplyTo(undefined)).to.equal(false);
    expect(isDirectReplyTo('amq.rabbitmq.reply-tox')).to.equal(false);
  });
});
