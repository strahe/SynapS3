import assert from 'node:assert/strict'
import test from 'node:test'
import {
  APIError,
  type ProviderReplacement,
  type ReplacementProviderCandidate,
  type StorageDataSetSummary,
} from '../src/api/client.ts'
import {
  activeReplacements,
  dataSetGenerationLabel,
  dataSetGenerationTone,
  dataSetSetupMessage,
  providerCandidateDisabledReason,
  providerCandidateLabel,
  providerCandidateMatches,
  providerCandidateNote,
  providerCandidateRefusalWarning,
  providerCandidateRegistryLine,
  providerSelectionBlockedReason,
  replacementConfirmationDescription,
  replacementConfirmationSummary,
  replacementErrorMessage,
  replacementNextStep,
  replacementRetryable,
  replacementStatusLabel,
  replacementStatusTone,
} from '../src/lib/provider-replacement.ts'

function dataSet(overrides: Partial<StorageDataSetSummary> = {}): StorageDataSetSummary {
  return {
    id: 1,
    bucket_id: 1,
    copy_index: 0,
    generation: 1,
    is_current: true,
    replaceable: true,
    provider_id: '101',
    status: 'ready',
    committed_copies: 3,
    readable_copies: 3,
    physical_bytes: 1024 * 1024,
    referenced_version_count: 12,
    current_version_count: 4,
    created_at: '2026-08-01T00:00:00Z',
    updated_at: '2026-08-01T00:00:00Z',
    ...overrides,
  }
}

function replacement(overrides: Partial<ProviderReplacement> = {}): ProviderReplacement {
  return {
    id: 1,
    bucket_name: 'bucket',
    copy_index: 0,
    status: 'migrating',
    selection_mode: 'automatic',
    source: { id: 1, generation: 1, is_current: false, status: 'draining', provider_id: '101', data_set_id: '1001' },
    target: { id: 2, generation: 2, is_current: true, status: 'ready', provider_id: '202', data_set_id: '2002' },
    items_total: 10,
    items_copied: 3,
    progress: {
      scope: 'provider_replacement',
      phase: 'migrate',
      seeding_complete: true,
      items_total: 10,
      items_processed: 3,
      items_copied: 3,
      items_no_longer_needed: 0,
      items_pending: 7,
      items_active: 0,
      items_retrying: 0,
      items_waiting_source: 0,
      items_failed: 0,
      percent: 30,
    },
    last_error: null,
    termination_epoch: null,
    created_at: '2026-08-01T00:00:00Z',
    updated_at: '2026-08-01T00:00:00Z',
    ...overrides,
  }
}

test('confirmation uses referenced versions and bytes', () => {
  assert.equal(replacementConfirmationSummary(dataSet()), '12 versions · 1 MiB')
})

test('a superseded replacement retains its identity while unused storage retirement needs attention', () => {
  const stopped = replacement({ status: 'superseded', retirement_attention: true, retryable: true, retry_task_id: 42 })
  assert.deepEqual(activeReplacements([stopped]), [stopped])
  assert.equal(stopped.status, 'superseded')
  assert.equal(replacementRetryable(stopped), true)
  assert.equal(replacementNextStep(stopped), 'The unused data set could not be shut down. Check its retirement task.')
  assert.deepEqual(activeReplacements([replacement({ status: 'superseded' })]), [])
})

test('confirmation discloses late paid services only after a creation request', () => {
  const unsent = dataSet({ status: 'pending', data_set_id: undefined, client_data_set_id: undefined })
  assert.equal(replacementConfirmationDescription(unsent).includes('earlier request'), false)
  assert.equal(
    replacementConfirmationDescription({ ...unsent, client_data_set_id: '909' }).includes('will not close it'),
    true
  )
  for (const source of [unsent, dataSet({ data_set_id: '1001' })]) {
    assert.match(
      replacementConfirmationDescription({ ...source, replacement_has_late_service_risk: true }),
      /earlier request.*paid data set.*will not close it/
    )
  }
  assert.match(replacementConfirmationDescription(unsent), /New uploads that need this replica wait/)
  assert.doesNotMatch(replacementConfirmationDescription(dataSet({ data_set_id: '1001' })), /New uploads.*wait/)
})

test('only operator-owned states are retryable', () => {
  assert.equal(replacementRetryable(replacement({ status: 'failed', retryable: false })), false)
  assert.equal(replacementRetryable(replacement({ status: 'failed' })), true)
  assert.equal(replacementRetryable(replacement({ status: 'cleanup_attention' })), true)
  assert.equal(replacementRetryable(replacement({ status: 'failed', failure_reason: 'target_in_use' })), false)
  assert.equal(replacementRetryable(replacement({ status: 'failed', failure_reason: 'target_rejected' })), true)
  for (const status of ['preparing_target', 'migrating', 'waiting', 'retiring', 'completed', 'superseded'] as const) {
    assert.equal(replacementRetryable(replacement({ status })), false, status)
  }
})

test('a permanent target conflict stays visible without offering retry', () => {
  const stopped = replacement({
    status: 'failed',
    failure_reason: 'target_in_use',
    source: { ...replacement().source, id: 1, is_current: true, status: 'ready' },
    target: { ...replacement().target, id: 2, is_current: false },
  })
  assert.deepEqual(
    activeReplacements([stopped]).map((row) => row.id),
    [stopped.id]
  )
  assert.equal(replacementRetryable(stopped), false)
})

test('every replacement that still needs something is surfaced', () => {
  assert.deepEqual(activeReplacements([]), [])
  assert.deepEqual(activeReplacements([replacement({ status: 'completed' })]), [])
  assert.deepEqual(activeReplacements([replacement({ status: 'superseded' })]), [])
  assert.deepEqual(
    activeReplacements([
      replacement({ id: 7, status: 'waiting' }),
      replacement({ id: 8, status: 'cleanup_attention' }),
    ]).map((row) => row.id),
    [7, 8]
  )
})

test('states needing attention are visually distinct from progress', () => {
  assert.equal(replacementStatusTone('failed'), 'danger')
  assert.equal(replacementStatusTone('cleanup_attention'), 'danger')
  assert.equal(replacementStatusTone('waiting'), 'warning')
  assert.equal(replacementStatusTone('completed'), 'success')
  assert.equal(replacementStatusTone('migrating'), 'info')
})

test('generation labels describe the slot without internal state names', () => {
  assert.equal(dataSetGenerationLabel(dataSet()), 'Current')
  assert.equal(dataSetGenerationLabel(dataSet({ is_current: false, status: 'draining' })), 'Outgoing')
  assert.equal(dataSetGenerationLabel(dataSet({ is_current: false, status: 'retired' })), 'Retired')
  assert.equal(dataSetGenerationLabel(dataSet({ is_current: false, status: 'ready' })), 'Historical')
})

// The replica column is narrow. A label longer than about "Historical" is cut
// mid-word, which reads as nothing at all.
test('generation labels are short enough for the replica column', () => {
  const statuses = ['ready', 'pending', 'creating', 'failed', 'draining', 'retired']
  for (const status of statuses) {
    for (const isCurrent of [true, false]) {
      const label = dataSetGenerationLabel(dataSet({ is_current: isCurrent, status }))
      assert.ok(label.length <= 10, `${status}/${isCurrent} → ${label} (${label.length} chars)`)
    }
  }
})

// The replacement target has no service yet, so it is not current. Falling
// through to "Historical" pointed at the past for the generation that is
// arriving, and coloured ordinary progress as something to act on.
test('the generation being prepared is not labelled as a past one', () => {
  for (const status of ['pending', 'creating']) {
    const target = dataSet({ is_current: false, status, generation: 2 })
    assert.equal(dataSetGenerationLabel(target), 'Incoming', status)
    assert.equal(dataSetGenerationTone(target), 'info', status)
  }
  // A target whose service was never created is not "historical" either.
  assert.equal(dataSetGenerationLabel(dataSet({ is_current: false, status: 'failed' })), 'Failed')
  // The live generation is unaffected even before its own service settles.
  assert.equal(dataSetGenerationLabel(dataSet({ is_current: true, status: 'creating' })), 'Current')
})

// A typed conflict must tell the operator what to do, not echo a status code.
test('errors explain what to do next', () => {
  assert.equal(
    replacementErrorMessage(
      new APIError(
        'Restore the original wallet and network before replacing this provider.',
        409,
        'replacement_source_outcome_unknown'
      )
    ),
    'Restore the original wallet and network before replacing this provider.'
  )
  assert.equal(
    replacementErrorMessage(new APIError('conflict', 409, 'replacement_target_in_use')),
    'That provider already stores a replica of this bucket. Choose a different one.'
  )
  assert.equal(
    replacementErrorMessage(
      new APIError('A successful upload speed test is required.', 400, 'replacement_target_unavailable')
    ),
    'A successful upload speed test is required.'
  )
  assert.equal(
    replacementErrorMessage(new APIError('pending', 409, 'provider_speed_tests')),
    'Could not choose a provider until upload speed tests finish. Try again shortly.'
  )
  assert.equal(
    replacementErrorMessage(new APIError('unavailable', 503)),
    'Filecoin storage is unavailable right now. Try again once it recovers.'
  )
  assert.equal(replacementErrorMessage(new APIError('boom', 400)), 'boom')
  assert.equal(replacementErrorMessage(new Error('network down')), 'network down')
  assert.equal(replacementErrorMessage('nope'), 'Could not complete the request.')
})

test('stopped storage setup permits retry or another provider', () => {
  const refused = dataSet({
    status: 'pending',
    setup_error: 'Storage setup stopped. Retry or choose another provider.',
  })
  assert.match(dataSetSetupMessage(refused) ?? '', /choose another provider/)
  assert.match(
    replacementNextStep(
      replacement({
        status: 'failed',
        failure_reason: 'target_rejected',
        retryable: true,
        source: { ...replacement().source, is_current: true, status: 'pending', data_set_id: null },
        target: { ...replacement().target, is_current: false, status: 'creating', data_set_id: null },
      }),
      true
    ) ?? '',
    /different provider/
  )
  assert.match(
    dataSetSetupMessage(dataSet({ status: 'pending', replacement_blocked_reason: 'replacement_source_running' })) ?? '',
    /in progress/
  )
  assert.equal(dataSetSetupMessage(dataSet({ setup_error: refused.setup_error })), null)
})

// The two attention states have different consequences: one means the data has
// not moved, the other means it has and the old provider is still being paid
// for. Calling both "needs your attention" hid that difference.
test('failure and cleanup attention say different things', () => {
  const failed = replacementStatusLabel('failed')
  const attention = replacementStatusLabel('cleanup_attention')
  assert.notEqual(failed, attention)
  assert.match(replacementNextStep(replacement({ status: 'failed' })) ?? '', /finished/)
  assert.match(replacementNextStep(replacement({ status: 'cleanup_attention' })) ?? '', /still being paid for/)
})

// The card shows what happened and what to do; the recorded error is developer
// diagnostics and stays behind a detail view.
test('the next step never echoes the recorded error', () => {
  const row = replacement({
    status: 'failed',
    last_error: 'copy replacement item: pull: provider timed out (max retries reached)',
  })
  const step = replacementNextStep(row) ?? ''
  assert.ok(step.length > 0)
  assert.ok(!step.includes('max retries reached'))
})

test('funding waits stay visible while other replacement work continues', () => {
  const message = 'Waiting for Filecoin funding'
  for (const status of ['preparing_target', 'migrating', 'waiting', 'retiring'] as const) {
    const row = replacement({ status, wait_reason: 'funding', wait_message: message })
    assert.equal(replacementNextStep(row), message)
  }
  assert.equal(replacementNextStep(replacement({ status: 'migrating' })), null)
})

test('retryable migrations explain when to retry replication before the replacement', () => {
  const failed = replacement({ status: 'failed', retryable: true })
  assert.equal(
    replacementNextStep(failed),
    'If payments ended, go to Tasks and retry any affected “Replicate data” tasks that show Retry. Then retry the replacement.'
  )
  assert.doesNotMatch(replacementNextStep({ ...failed, retryable: false }) ?? '', /Replicate data/)
  const preparing = { ...failed.progress, phase: 'prepare' as const }
  assert.doesNotMatch(replacementNextStep({ ...failed, progress: preparing }) ?? '', /Replicate data/)
})

test('the next step offers a different provider only when one can be chosen', () => {
  const beforeHandover = replacement({ status: 'failed', source: { ...replacement().source, is_current: true } })
  assert.match(replacementNextStep(beforeHandover, true) ?? '', /different provider/)
  assert.ok(!(replacementNextStep(beforeHandover, false) ?? '').includes('different provider'))
  const afterHandover = replacement({ status: 'failed', source: { ...replacement().source, is_current: false } })
  const step = replacementNextStep(afterHandover) ?? ''
  assert.match(step, /Retry/)
  assert.ok(!step.includes('different provider'))
})

// A 5xx body is internal diagnostics. Anything the operator can act on arrives
// as a typed 4xx.
test('server faults do not surface internal text', () => {
  const message = replacementErrorMessage(new APIError('sql: transaction has already been committed', 500))
  assert.ok(!message.includes('sql:'))
  assert.match(message, /server logs/)
})

function candidate(overrides: Partial<ReplacementProviderCandidate> = {}): ReplacementProviderCandidate {
  return { provider_id: '303', manual_selectable: true, previously_used: false, ...overrides }
}

function savedProfile(name: string, location?: string): NonNullable<ReplacementProviderCandidate['provider_profile']> {
  return {
    provider_id: '303',
    name,
    description: '',
    service_provider_address: '',
    payee_address: '',
    active: true,
    service_url: 'https://provider.example',
    registry_snapshot: {
      version: 1,
      pdp_offering: location
        ? {
            min_piece_size_bytes: '0',
            max_piece_size_bytes: '0',
            storage_price_per_tib_per_day: '0',
            min_proving_period_epochs: '0',
            location,
            payment_token_address: '',
            ipni_piece: false,
            ipni_ipfs: false,
            ipni_peer_id: '',
            extra_capabilities_hex: {},
          }
        : null,
    },
    last_success_at: '2026-09-25T10:00:00Z',
  }
}

// The API refuses these choices, so the chooser has to say so rather than
// letting the operator find out from a 409.
test('a provider that cannot take the replica says why', () => {
  assert.equal(
    providerCandidateDisabledReason(candidate({ manual_selectable: false, manual_block_reason: 'current_source' })),
    'This is the provider being replaced'
  )
  assert.equal(
    providerCandidateDisabledReason(
      candidate({ manual_selectable: false, manual_block_reason: 'already_serves_bucket' })
    ),
    'Already stores a replica of this bucket'
  )
  // An unrecognised reason still has to read as a reason, not as a code.
  assert.equal(
    providerCandidateDisabledReason(candidate({ manual_selectable: false, manual_block_reason: 'something_new' })),
    'Cannot take this replica'
  )
  assert.equal(providerCandidateDisabledReason(candidate()), null)
})

test('recorded selection exclusions explain each known obstacle', () => {
  const reasons = {
    bucket_in_use: 'Already stores a replica of this bucket',
    context_open_failed: 'Could not prepare storage with this provider.',
    observation_missing: 'Health information is unavailable. Refresh this provider.',
    provider_inactive: 'Provider is not active.',
    provider_missing_pdp: 'Provider does not offer PDP storage.',
    provider_unhealthy: 'Provider health check failed.',
    service_url_missing: 'Provider has no service URL.',
    upload_speed_untested: 'Run an upload speed test before selecting this provider.',
    upload_speed_failed: 'The upload speed test failed. Retry it before selecting this provider.',
    previously_used: 'This provider has already been used by the bucket. Choose it manually to reuse it.',
    creation_refused: 'Recently refused to set up storage.',
  }
  for (const [reason, message] of Object.entries(reasons)) assert.equal(providerSelectionBlockedReason(reason), message)
  assert.equal(providerSelectionBlockedReason('unknown'), 'Provider unavailable')
})

test('a provider reads as its name and falls back to its registry ID', () => {
  assert.equal(
    providerCandidateLabel(
      candidate({
        provider_profile: savedProfile('Saved name'),
        provider_identity: { registry_provider_id: '303', name: 'Old cache' },
      })
    ),
    'Saved name'
  )
  assert.equal(providerCandidateLabel(candidate({ provider_profile: savedProfile('Acme') })), 'Acme')
  assert.equal(providerCandidateLabel(candidate()), 'Registry 303')
  // A blank name is not a name.
  assert.equal(providerCandidateLabel(candidate({ provider_profile: savedProfile('  ') })), 'Registry 303')
  assert.equal(
    providerCandidateLabel(
      candidate({ provider_identity: { registry_provider_id: '303', name: 'Uncollected cache' } })
    ),
    'Registry 303'
  )
})

test('stale and unavailable providers remain visible with concrete reasons', () => {
  assert.equal(
    providerCandidateDisabledReason(candidate({ manual_selectable: false, manual_block_reason: 'observation_stale' })),
    'Health information is out of date. Refresh this provider.'
  )
  assert.equal(
    providerCandidateDisabledReason(
      candidate({ manual_selectable: false, manual_block_reason: 'provider_unavailable' })
    ),
    'Provider is not currently available'
  )
  assert.equal(
    providerCandidateDisabledReason(
      candidate({ manual_selectable: false, manual_block_reason: 'profile_url_changed' })
    ),
    'The provider service URL changed. Refresh this provider to check its health.'
  )
})

// Automatic selection avoids a provider the bucket moved away from; choosing it
// manually stays allowed, so the note explains rather than blocks.
test('a previously used provider is choosable but flagged', () => {
  assert.equal(providerCandidateNote(candidate({ previously_used: true })), 'Used by this bucket before')
  assert.equal(providerCandidateNote(candidate()), null)
  assert.equal(providerCandidateNote(candidate({ manual_selectable: false, previously_used: true })), null)
})

// Automatic selection skips a provider that recently refused to set up storage;
// choosing it manually stays allowed, with the refusal shown ahead of earlier use.
test('a provider that refused setup is choosable with a warning', () => {
  const refused = candidate({
    creation_refused_at: new Date(Date.now() - 3 * 3600 * 1000).toISOString(),
    previously_used: true,
  })
  assert.equal(providerCandidateNote(refused), 'Refused to set up storage 3h ago')
  assert.equal(
    providerCandidateRefusalWarning(refused),
    'This provider refused to set up storage 3h ago and may refuse again.'
  )
  assert.equal(providerCandidateRefusalWarning(candidate()), null)
})

// Operators search by whichever they have to hand.
test('providers are searchable by name and by registry ID', () => {
  assert.equal(providerCandidateMatches(candidate({ provider_profile: savedProfile('Saved name') }), 'saved'), true)
  const acme = candidate({
    provider_id: '303',
    provider_profile: savedProfile('Acme Storage', 'Berlin'),
  })
  assert.equal(providerCandidateMatches(acme, 'acme'), true)
  assert.equal(providerCandidateMatches(acme, '303'), true)
  assert.equal(providerCandidateMatches(acme, 'berlin'), true)
  assert.equal(providerCandidateMatches(acme, ''), true)
  assert.equal(providerCandidateMatches(acme, 'zzz'), false)
  // A provider with no identity is still findable by ID.
  assert.equal(providerCandidateMatches(candidate({ provider_id: '404' }), '404'), true)
  assert.equal(providerCandidateMatches(candidate({ provider_id: '404' }), 'acme'), false)
})

// A bare number under the name reads as an index or a rank. The dashboard
// writes a provider ID as "Registry N" everywhere else.
test('the id line under a provider name says what the number is', () => {
  assert.equal(
    providerCandidateRegistryLine(
      candidate({ provider_id: '5', provider_profile: { ...savedProfile('Mongo2Stor'), provider_id: '5' } })
    ),
    'Registry 5'
  )
  // With no name the heading is already "Registry 5"; repeating it says nothing.
  assert.equal(providerCandidateRegistryLine(candidate({ provider_id: '5' })), null)
})
