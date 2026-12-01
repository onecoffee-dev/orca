import type { OrchestrationDb } from '../../../../../orchestration/db/orchestration-db'
import type { WorkerTerminalResourceRow } from '../../../../../orchestration/terminal-authority/release/worker-terminal-ownership'
import { readWorkerTerminalReleaseAttempt } from '../../../../../orchestration/db/worker-terminal/worker-terminal-release-attempt'
import type { WorkerReleaseReceipt } from './worker-release-completion'
import { releaseUnknownRecovery } from './worker-release-unknown-recovery'
import {
  archiveSummary,
  pendingReleaseRecovery,
  receiptForUnchangedRelease,
  supersededReleaseRecovery
} from './worker-terminal-resource-presentation'

export type WorkerReleaseAdmission =
  | { kind: 'current'; row: WorkerTerminalResourceRow }
  | { kind: 'answered'; receipt: WorkerReleaseReceipt }

/**
 * Whether the release admitted at `admittedAttempt` (the keep-open revision) may still act, decided from
 * the row as it is now. Evidence gathered before a keep-open never decides, or writes onto, a newer request.
 * Callers act on `current` with no await in between. `requireReleasing`: only a committed close is current.
 */
export function classifyReleaseRow(
  db: OrchestrationDb,
  dispatchId: string,
  resourceId: string,
  admittedAttempt: number,
  options: {
    requireReleasing?: boolean
    processAction?: WorkerReleaseReceipt['processAction']
  } = {}
): WorkerReleaseAdmission {
  const { requireReleasing = false, processAction = 'none' } = options
  const row = db.getWorkerTerminalResource(resourceId)
  const answered = (receipt: WorkerReleaseReceipt): WorkerReleaseAdmission => ({
    kind: 'answered',
    receipt
  })
  if (!row || row.owner_dispatch_id !== dispatchId || row.release_state === 'released') {
    // Another custody stays redacted; a settled row reads already released.
    return answered(receiptForUnchangedRelease(dispatchId, row, processAction))
  }
  const archive = archiveSummary(row)
  if (row.release_state === 'unknown') {
    return answered({
      dispatchId,
      state: 'release_unknown',
      processAction,
      archive,
      lastError: row.release_error ?? undefined,
      recovery: releaseUnknownRecovery(dispatchId)
    })
  }
  if (row.ownership_state !== 'owned' || row.release_state === 'retained') {
    return answered(receiptForUnchangedRelease(dispatchId, row, processAction))
  }
  if (row.release_state === 'not_requested') {
    // Keep open, then Allow Auto-Close, with no new request: nothing is pending and no hold is recorded.
    return answered({ dispatchId, state: 'retained', processAction, archive })
  }
  if (readWorkerTerminalReleaseAttempt(db, row.id) !== admittedAttempt) {
    return answered({
      dispatchId,
      state: 'release_pending',
      processAction,
      archive,
      recovery: supersededReleaseRecovery(dispatchId)
    })
  }
  if (requireReleasing && row.release_state !== 'releasing') {
    // This release's own request, not yet committed: pending, with no claim that anything superseded it.
    return answered({
      dispatchId,
      state: 'release_pending',
      processAction,
      archive,
      recovery: pendingReleaseRecovery(dispatchId)
    })
  }
  return { kind: 'current', row }
}

/** A release that stops without acting answers from the row as it is now. */
export function receiptForReleaseRow(
  db: OrchestrationDb,
  dispatchId: string,
  resourceId: string,
  admittedAttempt: number
): WorkerReleaseReceipt {
  const admission = classifyReleaseRow(db, dispatchId, resourceId, admittedAttempt)
  return admission.kind === 'answered'
    ? admission.receipt
    : receiptForUnchangedRelease(dispatchId, admission.row)
}

/** Identity or lease is unproven: retain the release it admitted, and only that one. */
export function retainUnproven(
  db: OrchestrationDb,
  dispatchId: string,
  resourceId: string,
  admittedAttempt: number
): WorkerReleaseReceipt {
  const admission = classifyReleaseRow(db, dispatchId, resourceId, admittedAttempt)
  if (admission.kind === 'answered') {
    return admission.receipt
  }
  return receiptForUnchangedRelease(
    dispatchId,
    db.revertWorkerTerminalReleaseToRetained(resourceId, 'identity_unproven', dispatchId)
  )
}

/** This dispatch still owns the row and a release of it is under way: requested or closing. */
export function holdsReleaseIntent(
  resource: WorkerTerminalResourceRow,
  dispatchId: string
): boolean {
  return (
    resource.owner_dispatch_id === dispatchId &&
    resource.ownership_state === 'owned' &&
    (resource.release_state === 'requested' || resource.release_state === 'releasing')
  )
}

/** This dispatch still owns the row and its close is committed. */
export function isStillReleasing(resource: WorkerTerminalResourceRow, dispatchId: string): boolean {
  return (
    resource.owner_dispatch_id === dispatchId &&
    resource.ownership_state === 'owned' &&
    resource.release_state === 'releasing'
  )
}
