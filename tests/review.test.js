import test from 'node:test';
import assert from 'node:assert/strict';
import { digest } from '../src/protocol/canonical.js';
import { environment, addSite, addDevice, envelope, subscribe, lease, ack, NOW } from './support.js';

function maintenance(ledger, id, sites) {
  return ledger.registerSubscription({ id, label: 'Maintenance ' + id, sites, mode: 'maintenance' });
}

function beginReview(ledger, device, reviewers, extra = {}) {
  return ledger.beginReview({ id: device.id, reviewers, ...extra });
}

test('maintenance can preview signed batches during review while forecast stays empty', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  ledger.ingest(envelope(device, 1));
  ledger.ingest(envelope(device, 2));

  const preview = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  assert.equal(preview.kind, 'preview');
  assert.deepEqual(preview.payload.map((item) => item.sequence), [1, 2]);
  assert.ok(preview.payload.every((item) => item.preview === true && item.formal === false));
  assert.match(preview.notice, /Preview only/);
  assert.equal(preview.payload[0].envelope.body.sequence, 1);
  const unchanged = ledger.record(device.id, 1);
  assert.equal(unchanged.status, 'pending');
  assert.equal(unchanged.receivedAt, NOW);
  assert.equal(unchanged.digest, digest(unchanged.envelope));

  assert.equal(lease(ledger, 'forecast').status, 'empty');
  assert.deepEqual(ledger.entitlement('forecast').formal, { eligible: true, previewEligible: false });
  assert.deepEqual(ledger.entitlement('ops').formal, { eligible: true, previewEligible: true });
  assert.equal(ledger.entitlement('ops').pendingPreview, 2);
  assert.throws(() => lease(ledger, 'forecast', 10, 1000, { kind: 'preview' }), { code: 'FORBIDDEN' });
});

test('maintenance preview confirmation never advances the forecast cursor', (t) => {
  const { ledger, reopen } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  ledger.ingest(envelope(device, 1));
  const preview = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  const receipt = ledger.ack({ id: 'ops', leaseId: preview.id, manifest: preview.manifest });
  assert.equal(receipt.kind, 'preview');
  assert.equal(receipt.previewCursor, 1);
  assert.equal(ledger.subscription('ops').previewCursor, 1);
  assert.equal(ledger.subscription('ops').cursor, 0);
  assert.equal(ledger.subscription('forecast').cursor, 0);
  assert.equal(lease(ledger, 'forecast').status, 'empty');
  assert.equal(ledger.reviewState(device.id).pending[0].review.previewed, true);
  assert.equal(reopen().subscription('forecast').cursor, 0);
  assert.equal(reopen().subscription('ops').previewCursor, 1);
});

test('approval releases an inspected batch and identical repeats create no new approval', (t) => {
  const { ledger, reopen } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  const ingested = ledger.ingest(envelope(device, 1));
  const request = {
    device: device.id,
    reviewer: 'alice',
    records: [ingested.recordId],
    decision: 'approved',
    basis: 'Cross-checked against the reference gauge',
  };
  const first = ledger.review(request);
  assert.equal(first.duplicated, false);
  assert.deepEqual(first.released.map((item) => item.sequence), [1]);
  assert.equal(ledger.record(device.id, 1).status, 'released');
  assert.throws(() => ledger.review({ ...request, reviewer: 'mallory' }), { code: 'FORBIDDEN' });
  assert.throws(() => ledger.review({ ...request, basis: 'Different reason' }), { code: 'CONFLICT' });
  const repeated = reopen().review(request);
  assert.equal(repeated.duplicated, true);
  assert.equal(repeated.decision.id, first.decision.id);
  assert.equal(ledger.decisions().length, 1);
  const delivery = lease(ledger, 'forecast');
  assert.deepEqual(delivery.payload.map((item) => item.sequence), [1]);
  assert.equal(delivery.payload[0].formal, true);
  assert.equal(delivery.payload[0].envelope.body.sequence, 1);
  assert.equal(ack(ledger, 'forecast', delivery).cursor, 1);
});

test('later batches stay pending through review and release only after approval', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  beginReview(ledger, device, ['alice']);
  const first = ledger.ingest(envelope(device, 1));
  const second = ledger.ingest(envelope(device, 2));
  const third = ledger.ingest(envelope(device, 3));
  assert.deepEqual([first.status, second.status, third.status], ['pending', 'pending', 'pending']);
  assert.deepEqual(ledger.progress(device.id).pending, [1, 2, 3]);

  const approved = ledger.review({
    device: device.id, reviewer: 'alice', records: [first.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.deepEqual(approved.released.map((item) => item.sequence), [1]);
  assert.equal(ledger.record(device.id, 2).status, 'pending');
  assert.deepEqual(lease(ledger, 'forecast').payload.map((item) => item.sequence), [1]);
  const approvedSecond = ledger.review({
    device: device.id, reviewer: 'alice', records: [second.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.deepEqual(approvedSecond.released.map((item) => item.sequence), [2]);
  assert.equal(ledger.reviewState(device.id).readiness.pendingCount, 1);
  assert.equal(ledger.reviewState(device.id).readiness.approvedCount, 0);
});

test('a rejected batch leaves an evidenced gap and later batches never appear as formal values', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  const first = ledger.ingest(envelope(device, 1));
  const second = ledger.ingest(envelope(device, 2));
  const rejected = ledger.review({
    device: device.id, reviewer: 'alice', records: [first.recordId],
    decision: 'rejected', basis: 'Reading disagrees with the reference instrument',
  });
  assert.equal(rejected.duplicated, false);
  assert.equal(ledger.record(device.id, 1).status, 'rejected');
  assert.equal(ledger.record(device.id, 2).status, 'pending');
  assert.deepEqual(ledger.progress(device.id).pending, [2]);
  assert.deepEqual(ledger.progress(device.id).rejected, [1]);
  assert.deepEqual(ledger.progress(device.id).missing, []);
  assert.equal(ledger.reviewState(device.id).readiness.status, 'review-rejected');

  const gaps = ledger.entitlement('forecast').gaps;
  assert.equal(gaps.length, 1);
  assert.deepEqual(gaps[0].segment, { from: 1, to: 2 });
  assert.equal(gaps[0].records[0].decisionId, rejected.decision.id);
  assert.equal(gaps[0].records[0].reviewer, 'alice');
  assert.equal(gaps[0].records[0].basis, 'Reading disagrees with the reference instrument');
  assert.equal(ledger.backlog('forecast').total, 0);
  assert.equal(lease(ledger, 'forecast').status, 'empty');

  // Approval of the later batch cannot cross the rejected predecessor.
  const approvedLater = ledger.review({
    device: device.id, reviewer: 'alice', records: [second.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.deepEqual(approvedLater.released, []);
  assert.equal(ledger.record(device.id, 2).status, 'pending');
  assert.equal(ledger.progress(device.id).through, 0);

  // Review decisions never rewrite the rejected original or its receipt metadata.
  const stored = ledger.record(device.id, 1);
  assert.equal(stored.receivedAt, NOW);
  assert.equal(stored.digest, digest(stored.envelope));
  assert.deepEqual(stored.envelope, envelope(device, 1));
});

test('unauthenticated and quarantined batches can never be approved into trusted data', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  beginReview(ledger, device, ['alice']);
  const forged = envelope(device, 1);
  forged.body.readings[0].value = 51;
  const authFailed = ledger.ingest(forged);
  assert.equal(authFailed.reason, 'SIGNATURE_INVALID');
  const outside = ledger.ingest(envelope(device, 2, {
    readings: [{ time: NOW - 2000, metric: 'temperature', unit: 'celsius', value: 110 }],
  }));
  assert.equal(outside.reason, 'METRIC_OUTSIDE_POLICY');
  assert.throws(() => ledger.review({
    device: device.id, reviewer: 'alice', records: [authFailed.id, outside.id],
    decision: 'approved', basis: 'Manual approval',
  }), { code: 'NOT_FOUND' });
  assert.deepEqual(ledger.reviewState(device.id).decisions, []);
  assert.equal(ledger.progress(device.id).through, 0);
});

test('devices outside review and records outside the registered scope are rejected', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const reviewed = addDevice(ledger, 'east', 'reviewed');
  const other = addDevice(ledger, 'east', 'other');
  beginReview(ledger, reviewed, ['alice']);
  const approved = ledger.ingest(envelope(reviewed, 1));
  // Another device cannot adopt this record, and the reviewed device cannot review unknowns.
  assert.throws(() => ledger.review({
    device: other.id, reviewer: 'alice', records: [approved.recordId],
    decision: 'approved', basis: 'Basis',
  }), { code: 'CONFLICT' });
  assert.throws(() => ledger.review({
    device: reviewed.id, reviewer: 'alice', records: [99],
    decision: 'rejected', basis: 'Basis',
  }), { code: 'NOT_FOUND' });
  const approvedNow = ledger.review({
    device: reviewed.id, reviewer: 'alice', records: [approved.recordId],
    decision: 'approved', basis: 'Basis',
  });
  assert.deepEqual(approvedNow.released.map((item) => item.sequence), [1]);
  // A released batch is no longer awaiting review and cannot be rejected retroactively.
  assert.throws(() => ledger.review({
    device: reviewed.id, reviewer: 'alice', records: [approved.recordId],
    decision: 'rejected', basis: 'Late change of mind',
  }), { code: 'CONFLICT' });
});

test('restart preserves review state while both subscription kinds continue independently', (t) => {
  const { ledger, reopen, advance } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  const first = ledger.ingest(envelope(device, 1));
  const second = ledger.ingest(envelope(device, 2));
  const preview = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  ack(ledger, 'ops', preview);

  advance(10);
  const restarted = reopen();
  const approval = restarted.review({
    device: device.id, reviewer: 'alice', records: [first.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.deepEqual(approval.released.map((item) => item.sequence), [1]);
  const secondApproval = restarted.review({
    device: device.id, reviewer: 'alice', records: [second.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.deepEqual(secondApproval.released.map((item) => item.sequence), [2]);

  const formal = lease(restarted, 'forecast');
  assert.deepEqual(formal.payload.map((item) => item.sequence), [1, 2]);
  assert.equal(ack(restarted, 'forecast', formal).cursor, 2);

  advance(10);
  const again = reopen();
  assert.equal(again.subscription('ops').previewCursor, 2);
  assert.equal(again.subscription('forecast').cursor, 2);
  assert.equal(again.reviewState(device.id).readiness.status, 'reviewed');
  assert.equal(again.reviewState(device.id).decisions.length, 2);
  assert.equal(reopen().lease({ id: 'forecast', maximum: 1, ttlMs: 1000 }).status, 'empty');
});

test('preview expired or abandoned stays unconfirmed and never advances either formal delivery', (t) => {
  const { ledger, advance } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  ledger.ingest(envelope(device, 1));
  const preview = lease(ledger, 'ops', 10, 20, { kind: 'preview' });
  advance(20);
  assert.throws(() => ledger.ack({ id: 'ops', leaseId: preview.id, manifest: preview.manifest }),
    { code: 'CONFLICT' });
  const next = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  assert.notEqual(next.id, preview.id);
  assert.equal(ledger.history('ops')[0].reason, 'LEASE_EXPIRED');
  const second = ledger.abandon({ id: 'ops', leaseId: next.id });
  assert.equal(second.reason, 'ABANDONED');
  assert.equal(ledger.subscription('ops').previewCursor, 0);
  assert.equal(ledger.subscription('ops').cursor, 0);
  assert.equal(ledger.subscription('forecast').cursor, 0);
  const again = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  assert.deepEqual(again.items, next.items);
  assert.equal(ledger.reviewState(device.id).pending[0].review.previewed, false);
  assert.equal(ledger.reviewState(device.id).pending[0].previews.length, 0);
});

test('preview confirmation recorded before approval is retained but does not approve', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  subscribe(ledger, 'forecast', ['east']);
  maintenance(ledger, 'ops', ['east']);
  beginReview(ledger, device, ['alice']);
  const first = ledger.ingest(envelope(device, 1));
  const preview = lease(ledger, 'ops', 10, 1000, { kind: 'preview' });
  ledger.ack({ id: 'ops', leaseId: preview.id, manifest: preview.manifest });
  assert.equal(ledger.record(device.id, 1).status, 'pending');
  assert.equal(lease(ledger, 'forecast').status, 'empty');
  const approval = ledger.review({
    device: device.id, reviewer: 'alice', records: [first.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.equal(approval.decision.previewedRecords[0], first.recordId);
  assert.equal(ledger.reviewState(device.id).pending.length, 0);
  assert.equal(ledger.record(device.id, 1).review.previewed, true);
});

test('expectedDecisionId guards against decisions recorded meanwhile', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const device = addDevice(ledger, 'east', 'sensor');
  beginReview(ledger, device, ['alice']);
  const first = ledger.ingest(envelope(device, 1));
  const second = ledger.ingest(envelope(device, 2));
  ledger.review({
    device: device.id, reviewer: 'alice', records: [first.recordId],
    decision: 'approved', basis: 'Reference gauge agrees',
  });
  assert.throws(() => ledger.review({
    device: device.id, reviewer: 'alice', records: [second.recordId],
    decision: 'approved', basis: 'Reference gauge agrees', expectedDecisionId: 0,
  }), { code: 'CONFLICT' });
  const guarded = ledger.review({
    device: device.id, reviewer: 'alice', records: [second.recordId],
    decision: 'approved', basis: 'Reference gauge agrees', expectedDecisionId: 1,
  });
  assert.equal(guarded.duplicated, false);
  assert.equal(ledger.decisions({ device: device.id }).length, 2);
  assert.deepEqual(ledger.decisions({ after: 1 }).map((decision) => decision.id), [2]);
});

test('restart with later arrivals in review keeps both subscription streams independent', (t) => {
  const { ledger, reopen, advance } = environment(t);
  addSite(ledger, 'east');
  addSite(ledger, 'west');
  const east = addDevice(ledger, 'east', 'sensor');
  const west = addDevice(ledger, 'west', 'plain');
  subscribe(ledger, 'forecast', ['east', 'west']);
  maintenance(ledger, 'ops', ['east', 'west']);
  beginReview(ledger, east, ['alice']);
  ledger.ingest(envelope(east, 2));
  advance(1);
  const restarted = reopen();
  const later = restarted.ingest(envelope(east, 3));
  const westOne = restarted.ingest(envelope(west, 1));
  assert.equal(later.status, 'pending');
  assert.equal(westOne.status, 'released');
  assert.deepEqual(restarted.lease({ id: 'ops', maximum: 10, ttlMs: 1000, kind: 'preview' }).
    payload.map((item) => item.sequence), [2, 3]);
  const formal = restarted.lease({ id: 'forecast', maximum: 10, ttlMs: 1000 });
  assert.deepEqual(formal.payload.map((item) => [item.device, item.sequence]), [['plain', 1]]);
  assert.equal(restarted.ack({ id: 'forecast', leaseId: formal.id, manifest: formal.manifest }).cursor, 1);
  const preview = restarted.lease({ id: 'ops', maximum: 10, ttlMs: 1000, kind: 'preview' });
  assert.deepEqual(preview.payload.map((item) => item.sequence), [2, 3]);
  const previewReceipt = restarted.ack({ id: 'ops', leaseId: preview.id, manifest: preview.manifest });
  assert.equal(previewReceipt.previewCursor, preview.through);
  assert.notEqual(preview.through, 1);
  assert.equal(restarted.subscription('forecast').cursor, 1);
  assert.equal(restarted.reviewState(east.id).readiness.status, 'awaiting-review');
  const sameAgain = reopen();
  assert.equal(sameAgain.subscription('ops').previewCursor, preview.through);
  assert.equal(sameAgain.subscription('forecast').cursor, 1);
});

test('other devices keep delivering while one device awaits or loses review', (t) => {
  const { ledger } = environment(t);
  addSite(ledger, 'east');
  const held = addDevice(ledger, 'east', 'held', {});
  const free = addDevice(ledger, 'east', 'free');
  // The pending budget accommodates the three held batches ahead of the free device's delivery.
  subscribe(ledger, 'forecast', ['east']);
  beginReview(ledger, held, ['alice']);
  ledger.ingest(envelope(held, 1));
  ledger.ingest(envelope(held, 2));
  const freeRecord = ledger.ingest(envelope(free, 1));
  assert.equal(freeRecord.status, 'released');
  const third = ledger.ingest(envelope(held, 3));
  assert.equal(third.outcome, 'accepted');
  const delivery = lease(ledger, 'forecast');
  assert.deepEqual(delivery.payload.map((item) => item.device), ['free']);
  assert.equal(ack(ledger, 'forecast', delivery).cursor, 1);
  assert.equal(ledger.reviewState(held.id).pending.length, 3);
  assert.equal(ledger.reviewState(held.id).readiness.status, 'awaiting-review');
  assert.equal(ledger.record(held.id, 3).status, 'pending');
});
