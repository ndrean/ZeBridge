import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ZeBridge } from './libzb.ts';

// The power-loss check's read (`messageIdAt`): a refused read and a leader election both arrive as a
// timeout, and the stream's info tells them apart. Twin of libzb's `Transport.msgAtTold` live test.
function client() {
  const logs: string[] = [];
  const c: any = Object.create(ZeBridge.prototype);
  Object.assign(c, { msgCheckOff: false, appendLog: (_src: string, text: string, level: string) => logs.push(`${level} ${text}`) });
  return { c, logs };
}
const timeout = () => { throw Object.assign(new Error('TIMEOUT'), { code: 'TIMEOUT' }); };
const msg = (id: string) => ({ header: { get: (k: string) => (k === 'Nats-Msg-Id' ? id : '') } });

test('an unanswered read while the stream does not answer either: an election or an outage, noted, grants not named', async () => {
  const { c, logs } = client();
  const jsm = { direct: { getMessage: async () => timeout() }, streams: { info: async () => timeout() } };
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), null);
  assert.equal(c.msgCheckOff, true);
  assert.deepEqual(logs, ['INFO CDC_acme: the message at 7 cannot be read and the stream does not answer — a NATS leader election or an outage; the power-loss check is skipped this pass']);
});

test('a read refused while the stream answers: the grants', async () => {
  const { c, logs } = client();
  const jsm = { direct: { getMessage: async () => timeout() }, streams: { info: async () => ({}) } };
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), null);
  assert.equal(logs.length, 1);
  assert.match(logs[0], /^WARNING CDC_acme: the message at 7 cannot be read while the stream answers — the hub's client grants lack direct reads/);
});

test('an election that ends between the two reads: the second read answers, nothing is logged', async () => {
  const { c, logs } = client();
  let reads = 0;
  const jsm = { direct: { getMessage: async () => (++reads === 1 ? timeout() : msg('m-7')) }, streams: { info: async () => ({}) } };
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), 'm-7');
  assert.equal(c.msgCheckOff, false);
  assert.deepEqual(logs, []);
});
