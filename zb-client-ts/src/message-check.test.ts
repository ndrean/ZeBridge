import { test } from 'node:test';
import assert from 'node:assert/strict';
import { ZeBridge } from './libzb.ts';

// The power-loss check's read (`messageIdAt`): a refused read and an unanswered one (a leader election)
// get different lines. nats.js 3.5 fails a refused request at once with a RequestError whose cause is a
// PermissionViolationError (measured against a nats-server denying $JS.API.DIRECT.GET.>); an election is a
// timeout. Twin of libzb's `Transport.msgAtTold` live test.
function client() {
  const logs: string[] = [];
  const c: any = Object.create(ZeBridge.prototype);
  Object.assign(c, { msgCheckOff: false, appendLog: (_src: string, text: string, level: string) => logs.push(`${level} ${text}`) });
  return { c, logs };
}
const reading = (fail: () => never) => ({ direct: { getMessage: async () => fail() } });

test('a read that fails without a refusal (a leader election, an outage): noted, grants not named', async () => {
  const { c, logs } = client();
  const jsm = reading(() => { throw Object.assign(new Error('TIMEOUT'), { name: 'TimeoutError' }); });
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), null);
  assert.equal(c.msgCheckOff, true);
  assert.deepEqual(logs, ['INFO CDC_acme: the message at 7 cannot be read, and the hub did not refuse it — a NATS leader election or an outage; the power-loss check is skipped this pass']);
});

test('a read the hub refuses: the grants', async () => {
  const { c, logs } = client();
  const cause = Object.assign(new Error('Permissions Violation for Publish to "$JS.API.DIRECT.GET.CDC_acme"'), { name: 'PermissionViolationError' });
  const jsm = reading(() => { throw Object.assign(new Error(cause.message, { cause }), { name: 'RequestError' }); });
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), null);
  assert.equal(c.msgCheckOff, true);
  assert.deepEqual(logs, ["WARNING CDC_acme: the message at 7 cannot be read: the hub refuses it — the client grants lack direct reads (bridge --init-nats --check, then --update); the power-loss check is skipped this pass"]);
});

test('no message at the position is an answer, not a failure', async () => {
  const { c, logs } = client();
  const jsm = reading(() => { throw Object.assign(new Error('no message found'), { code: 404 }); });
  assert.equal(await c.messageIdAt(jsm, 'CDC_acme', 7), '');
  assert.equal(c.msgCheckOff, false);
  assert.deepEqual(logs, []);
});

test('a refusal of another message does not make a failed read refused', async () => {
  // nats.js 3.5, measured: a publish to a denied subject just before a read of a missing stream gives a
  // RequestError caused by NoRespondersError, not by the earlier PermissionViolationError.
  const { c, logs } = client();
  const cause = Object.assign(new Error("no responders: '$JS.API.DIRECT.GET.ZB_NONE'"), { name: 'NoRespondersError' });
  const jsm = reading(() => { throw Object.assign(new Error(cause.message, { cause }), { name: 'RequestError' }); });
  assert.equal(await c.messageIdAt(jsm, 'ZB_NONE', 1), null);
  assert.equal(logs.length, 1);
  assert.match(logs[0], /^INFO ZB_NONE: the message at 1 cannot be read, and the hub did not refuse it/);
});
