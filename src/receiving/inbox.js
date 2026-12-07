import { summarize, validateEnvelope } from '../protocol/envelope.js';
import { digest } from '../protocol/canonical.js';
import {
  fields, identifier, integer, list, lookup, text, requireCondition, clone,
} from '../protocol/validation.js';

function newReview() {
  return {
    status: null,
    decisionId: null,
    reviewer: null,
    basis: null,
    decidedAt: null,
    previewed: false,
  };
}

function reviewMatches(entry, device, reviewer, decision, basis, records) {
  if (entry.device !== device || entry.reviewer !== reviewer
      || entry.decision !== decision || entry.basis !== basis) {
    return false;
  }
  const submitted = records
    .map((record) => ({ recordId: record.id, digest: record.digest }))
    .sort((a, b) => a.recordId - b.recordId);
  const stored = entry.records
    .map((item) => ({ recordId: item.recordId, digest: item.digest }))
    .sort((a, b) => a.recordId - b.recordId);
  return digest(stored) === digest(submitted);
}

export class Inbox {
  constructor(state, registry) {
    this.state = state;
    this.registry = registry;
  }

  streamFor(device) {
    if (!Object.hasOwn(this.state.streams, device)) {
      this.state.streams[device] = {
        device,
        through: 0,
        lastCapturedAt: null,
        records: {},
        pending: 0,
      };
    }
    return this.state.streams[device];
  }

  recordAttempt(summary, decision, now) {
    const entry = {
      id: this.state.nextAttempt++,
      receivedAt: now,
      summary: clone(summary),
      ...clone(decision),
    };
    this.state.attempts.push(entry);
    return clone(entry);
  }

  rejected(summary, reason, now, evidence, envelope) {
    const result = { outcome: 'rejected', reason };
    if (evidence) {
      result.evidence = evidence;
      result.quarantined = true;
    }
    const attempt = this.recordAttempt(summary, result, now);
    if (envelope && evidence) {
      this.state.quarantine[attempt.id] = {
        attemptId: attempt.id,
        envelope: clone(envelope),
        evidence: clone(evidence),
        reason,
      };
    }
    return attempt;
  }

  ingest(envelope, now) {
    validateEnvelope(envelope);
    const summary = summarize(envelope);
    const stream = this.state.streams[summary.device];
    const previous = stream && stream.records[summary.sequence];
    if (previous && previous.digest === summary.digest) {
      return this.recordAttempt(summary, {
        outcome: 'duplicate',
        recordId: previous.id,
        status: previous.status,
      }, now);
    }

    const auth = this.registry.inspect(envelope, now);
    if (!auth.allowed) {
      return this.rejected(summary, auth.reason, now, auth.evidence, envelope);
    }
    const current = this.streamFor(summary.device);
    if (previous) {
      return this.rejected(summary, 'SEQUENCE_CONFLICT', now, auth.evidence, envelope);
    }
    if (summary.sequence <= current.through) {
      return this.rejected(summary, 'SEQUENCE_ALREADY_CLOSED', now, auth.evidence, envelope);
    }
    const ahead = summary.sequence - current.through - 1;
    if (ahead > auth.rules.maxGap) {
      return this.rejected(summary, 'GAP_EXCEEDS_POLICY', now, auth.evidence, envelope);
    }
    if (ahead > 0 && this.occupancy(current) >= auth.rules.maxPending) {
      return this.rejected(summary, 'PENDING_LIMIT_REACHED', now, auth.evidence, envelope);
    }

    // Compare against both accepted neighbors; arrival order must not change the capture chronology.
    const earlier = this.neighbor(current, summary.sequence, -1);
    const later = this.neighbor(current, summary.sequence, 1);
    if ((earlier && earlier.capturedAt > summary.capturedAt)
        || (later && later.capturedAt < summary.capturedAt)) {
      return this.rejected(summary, 'CAPTURE_ORDER_CONFLICT', now, auth.evidence, envelope);
    }
    const record = {
      ...summary,
      id: this.state.nextRecord++,
      receivedAt: now,
      envelope: clone(envelope),
      evidence: clone(auth.evidence),
      status: 'pending',
      releasedAt: null,
      releaseIndex: null,
      review: newReview(),
      previews: [],
    };
    current.records[record.sequence] = record;
    current.pending++;
    const released = this.releaseContiguous(current, now);
    this.refreshReview(current, now);
    return this.recordAttempt(summary, {
      outcome: 'accepted',
      recordId: record.id,
      status: record.status,
      evidence: record.evidence,
      released,
    }, now);
  }

  occupancy(stream) {
    // The pending budget bounds batches waiting for earlier sequence positions. Records already
    // rejected by review keep their evidence but no longer wait for release.
    return Object.values(stream.records)
      .filter((record) => record.status === 'pending').length;
  }

  neighbor(stream, sequence, direction) {
    let result;
    for (const record of Object.values(stream.records)) {
      if (direction === -1 && record.sequence < sequence
          && (!result || record.sequence > result.sequence)) {
        result = record;
      }
      if (direction === 1 && record.sequence > sequence
          && (!result || record.sequence < result.sequence)) {
        result = record;
      }
    }
    return result;
  }

  clear(record) {
    // A record is formally releasable when it sits directly after the released prefix, it is
    // not rejected, and either the device is not under review or a reviewer approved this batch.
    const device = this.state.devices[record.device];
    return record.status === 'pending'
      && record.review?.status !== 'rejected'
      && (device.review === null || record.review?.status === 'approved');
  }

  releaseContiguous(stream, now) {
    const released = [];
    let next = stream.records[stream.through + 1];
    while (next && this.clear(next)) {
      next.status = 'released';
      next.releasedAt = now;
      next.releaseIndex = this.state.nextRelease++;
      stream.through = next.sequence;
      stream.pending--;
      stream.lastCapturedAt = next.capturedAt;
      this.state.released.push({ device: stream.device, sequence: next.sequence });
      released.push({
        recordId: next.id,
        sequence: next.sequence,
        releaseIndex: next.releaseIndex,
      });
      next = stream.records[stream.through + 1];
    }
    return released;
  }

  refreshReview(stream, now) {
    const device = this.state.devices[stream.device];
    if (device.review === null || device.reviewReadiness === null) {
      return;
    }
    const counts = { pendingCount: 0, previewedCount: 0, approvedCount: 0, rejectedCount: 0, decidedCount: 0 };
    for (const record of Object.values(stream.records)) {
      if (record.status === 'pending') {
        counts.pendingCount++;
        if (record.review?.status === 'approved') {
          counts.approvedCount++;
        }
        if (record.review?.previewed) {
          counts.previewedCount++;
        }
      }
      if (record.status === 'rejected') {
        counts.rejectedCount++;
      }
      if (record.review?.decisionId != null) {
        counts.decidedCount++;
      }
    }
    device.reviewReadiness.pendingCount = counts.pendingCount;
    device.reviewReadiness.approvedCount = counts.approvedCount;
    device.reviewReadiness.rejectedCount = counts.rejectedCount;
    device.reviewReadiness.previewedCount = counts.previewedCount;
    device.reviewReadiness.status = counts.rejectedCount > 0 ? 'review-rejected'
      : counts.pendingCount > 0 ? 'awaiting-review' : 'reviewed';
    device.reviewReadiness.lastDecision = this.state.decisions
      .filter((decision) => decision.device === stream.device)
      .at(-1)?.id ?? device.reviewReadiness.lastDecision;
    device.reviewReadiness.decidedCount = counts.decidedCount;
    device.reviewReadiness.updatedAt = now;
  }

  recordsFor(device) {
    return Object.values(this.state.streams[device]?.records ?? {});
  }

  pendingRecords(device) {
    return this.recordsFor(device)
      .filter((record) => record.status === 'pending')
      .sort((a, b) => a.sequence - b.sequence);
  }

  review(input, now) {
    fields(input, ['device', 'reviewer', 'records', 'decision', 'basis'], ['expectedDecisionId']);
    const deviceId = identifier(input.device, 'device');
    const device = lookup(this.state.devices, deviceId, 'device');
    requireCondition(device.review !== null, 'CONFLICT', 'device is not under reliability review');
    const reviewer = identifier(input.reviewer, 'reviewer');
    requireCondition(device.review.reviewers.includes(reviewer), 'FORBIDDEN',
      'reviewer is not registered for this device');
    text(input.basis, 'basis');
    requireCondition(['approved', 'rejected'].includes(input.decision), 'INVALID_INPUT',
      'decision must be approved or rejected');
    list(input.records, 'records', 1, 100).every((recordId) => integer(recordId, 'record id', 1));
    const byId = new Map(this.recordsFor(deviceId).map((record) => [record.id, record]));
    const records = input.records.map((recordId) => {
      requireCondition(byId.has(recordId), 'NOT_FOUND', 'record not found for device', { recordId });
      const record = byId.get(recordId);
      requireCondition(record.device === deviceId, 'FORBIDDEN', 'record belongs to another device');
      return record;
    });
    requireCondition(new Set(records.map((record) => record.id)).size === records.length,
      'INVALID_INPUT', 'records must not repeat');

    // Repeating an identical submission resolves to the stored decision; no new approval appears.
    const repeated = this.state.decisions.find((entry) => reviewMatches(
      entry, deviceId, reviewer, input.decision, input.basis, records,
    ));
    if (repeated) {
      return {
        decision: clone(repeated),
        duplicated: true,
        released: [],
        readiness: clone(device.reviewReadiness),
      };
    }
    if (input.expectedDecisionId !== undefined) {
      integer(input.expectedDecisionId, 'expectedDecisionId', 0);
      const latest = this.state.decisions.filter((entry) => entry.device === deviceId).at(-1);
      requireCondition(input.expectedDecisionId === (latest?.id ?? 0),
        'CONFLICT', 'a different review decision was recorded meanwhile');
    }

    for (const record of records) {
      requireCondition(record.device === deviceId, 'FORBIDDEN', 'record belongs to another device');
      requireCondition(record.status === 'pending', 'CONFLICT',
        'record is not awaiting review', { recordId: record.id, status: record.status });
      requireCondition(record.review.status === null, 'CONFLICT', 'record already decided',
        { recordId: record.id, decisionId: record.review.decisionId });
    }
    const stored = {
      id: this.state.nextDecision++,
      device: deviceId,
      site: device.site,
      reviewer,
      decision: input.decision,
      basis: input.basis,
      records: records
        .map((record) => ({ recordId: record.id, sequence: record.sequence, digest: record.digest }))
        .sort((a, b) => a.recordId - b.recordId),
      previewedRecords: records.filter((record) => (record.previews ?? []).length > 0)
        .map((record) => record.id),
      decidedAt: now,
    };
    this.state.decisions.push(stored);
    let rejectedCount = 0;
    for (const record of records) {
      record.review.status = input.decision;
      record.review.decisionId = stored.id;
      record.review.reviewer = reviewer;
      record.review.basis = input.basis;
      record.review.decidedAt = now;
      record.review.previewed = record.previews.length > 0;
      if (input.decision === 'rejected') {
        record.status = 'rejected';
        rejectedCount++;
      }
    }
    const stream = this.state.streams[deviceId];
    // stream.pending is maintained by ingest and releaseContiguous, not by review decisions.
    const released = input.decision === 'approved' ? this.releaseContiguous(stream, now) : [];
    this.refreshReview(stream, now);
    return {
      decision: clone(stored),
      duplicated: false,
      released,
      readiness: clone(device.reviewReadiness),
    };
  }

  reviewState(deviceId) {
    const device = lookup(this.state.devices, identifier(deviceId, 'device'), 'device');
    const entries = this.state.decisions
      .filter((decision) => decision.device === device.id)
      .map(clone);
    return {
      device: device.id,
      site: device.site,
      review: device.review === null ? null : clone(device.review),
      readiness: device.reviewReadiness === null ? null : clone(device.reviewReadiness),
      pending: this.pendingRecords(device.id).map((record) => ({
        recordId: record.id,
        sequence: record.sequence,
        digest: record.digest,
        review: clone(record.review),
        previews: clone(record.previews),
      })),
      rejected: this.recordsFor(device.id)
        .filter((record) => record.status === 'rejected')
        .sort((a, b) => a.sequence - b.sequence)
        .map((record) => ({
          recordId: record.id,
          sequence: record.sequence,
          digest: record.digest,
          review: clone(record.review),
        })),
      decisions: entries,
    };
  }

  previewable(device, sites, afterRecordId) {
    const siteSet = new Set(sites);
    return this.recordsFor(device)
      .filter((record) => record.status === 'pending' && siteSet.has(record.site)
        && record.id > afterRecordId)
      .map((record) => ({
        recordId: record.id,
        device: record.device,
        site: record.site,
        sequence: record.sequence,
        digest: record.digest,
        review: clone(record.review),
        formal: false,
        preview: true,
      }))
      .sort((a, b) => a.recordId - b.recordId);
  }

  previewableSites(sites, afterRecordId) {
    const result = [];
    for (const device of Object.keys(this.state.streams).sort()) {
      result.push(...this.previewable(device, sites, afterRecordId));
    }
    return result.sort((a, b) => a.recordId - b.recordId);
  }

  markPreviewed(device, sequence, subscription, leaseId, now) {
    const record = this.state.streams[device]?.records[sequence];
    requireCondition(record, 'NOT_FOUND', 'preview record not found', { device, sequence });
    record.previews.push({ subscription, leaseId, acknowledgedAt: now });
    record.review.previewed = true;
  }

  progress(device) {
    identifier(device, 'device');
    this.registry.device(device);
    const stream = this.state.streams[device];
    if (!stream) {
      return { device, through: 0, pending: [], missing: [], lastCapturedAt: null };
    }
    const pending = this.pendingRecords(device).map((record) => record.sequence);
    const rejected = this.recordsFor(device)
      .filter((record) => record.status === 'rejected')
      .map((record) => record.sequence)
      .sort((a, b) => a - b);
    const occupied = [...pending, ...rejected].sort((a, b) => a - b);
    const missing = [];
    let cursor = stream.through + 1;
    for (const seq of occupied) {
      if (cursor < seq) {
        missing.push({ from: cursor, to: seq - 1 });
      }
      cursor = seq + 1;
    }
    const result = {
      device, through: stream.through, pending, missing, lastCapturedAt: stream.lastCapturedAt,
    };
    if (rejected.length) {
      result.rejected = rejected;
    }
    return result;
  }

  record(device, sequence) {
    identifier(device, 'device');
    integer(sequence, 'sequence', 1);
    const stream = lookup(this.state.streams, device, 'device stream');
    return clone(lookup(stream.records, sequence, 'record'));
  }

  releasedAfter(index, sites, maximum) {
    integer(index, 'release index');
    integer(maximum, 'maximum', 1, 1000);
    const siteSet = new Set(sites);
    const result = [];
    for (let offset = index; offset < this.state.released.length; offset++) {
      const location = this.state.released[offset];
      const record = this.state.streams[location.device].records[location.sequence];
      if (siteSet.has(record.site)) {
        result.push(clone(record));
      }
      if (result.length === maximum) {
        break;
      }
    }
    return result;
  }

  formalGaps(sites) {
    const siteSet = new Set(sites);
    const gaps = [];
    for (const device of Object.keys(this.state.streams).sort()) {
      const stream = this.state.streams[device];
      const rejected = this.recordsFor(device)
        .filter((record) => record.status === 'rejected' && siteSet.has(record.site))
        .sort((a, b) => a.sequence - b.sequence);
      if (!rejected.length) {
        continue;
      }
      const highest = Math.max(...this.recordsFor(device).map((record) => record.sequence));
      gaps.push({
        device,
        site: rejected[0].site,
        segment: { from: stream.through + 1, to: highest },
        blockedThrough: stream.through,
        records: rejected.map((record) => ({
          recordId: record.id,
          sequence: record.sequence,
          digest: record.digest,
          decisionId: record.review.decisionId,
          reviewer: record.review.reviewer,
          basis: record.review.basis,
          decidedAt: record.review.decidedAt,
        })),
      });
    }
    return gaps;
  }

  attempts(query = {}) {
    if (query.device !== undefined) {
      identifier(query.device, 'device');
    }
    if (query.outcome !== undefined) {
      requireCondition(['accepted', 'rejected', 'duplicate'].includes(query.outcome),
        'INVALID_INPUT', 'invalid outcome filter');
    }
    const after = query.after ?? 0;
    const limit = query.limit ?? 100;
    integer(after, 'after');
    integer(limit, 'limit', 1, 1000);
    return this.state.attempts
      .filter((item) => item.id > after && (query.device === undefined || item.summary.device === query.device)
        && (query.outcome === undefined || item.outcome === query.outcome))
      .slice(0, limit)
      .map(clone);
  }

  quarantine(id) {
    integer(id, 'attempt id', 1);
    return clone(lookup(this.state.quarantine, id, 'quarantined envelope'));
  }

  status() {
    const counter = { accepted: 0, rejected: 0, duplicate: 0 };
    const reasons = {};
    for (const attempt of this.state.attempts) {
      counter[attempt.outcome]++;
      if (attempt.reason) {
        reasons[attempt.reason] = (reasons[attempt.reason] ?? 0) + 1;
      }
    }
    const streams = Object.keys(this.state.streams).sort().map((device) => this.progress(device));
    return {
      attempts: counter,
      rejectionReasons: reasons,
      quarantined: Object.keys(this.state.quarantine).length,
      released: this.state.released.length,
      decisions: this.state.decisions.length,
      streams,
    };
  }
}
