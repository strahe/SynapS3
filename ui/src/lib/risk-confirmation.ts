import type { SettingsEditableConfig, SettingsFieldMetadata } from '@/api/client'

export type SettingsRiskSeverity = 'medium' | 'high'
export type SettingsRiskConfirmation = 'review' | 'strong'

export interface SettingsRiskChange {
  field: string
  label: string
  from: string
  to: string
  severity: SettingsRiskSeverity
  reason: string
}

export function confirmationMatches(input: string, target: string) {
  return input === target
}

export function classifySettingsRisk(change: SettingsRiskChange): SettingsRiskConfirmation {
  return change.severity === 'high' ? 'strong' : 'review'
}

export function settingsRiskNeedsStrongConfirmation(changes: SettingsRiskChange[]) {
  return changes.some((change) => classifySettingsRisk(change) === 'strong')
}

export function collectSettingsRiskChanges(
  initial: SettingsEditableConfig,
  next: SettingsEditableConfig,
  envManaged: Record<string, string>,
  metadata: Record<string, SettingsFieldMetadata>,
  conflicts: Pick<SettingsRiskChange, 'field' | 'from' | 'to'>[] = []
) {
  const changes: SettingsRiskChange[] = []

  const addChanged = (
    field: string,
    from: string | number | boolean,
    to: string | number | boolean,
    severity: SettingsRiskSeverity,
    reason: string
  ) => {
    pushRiskChange(changes, metadata, envManaged, field, from, to, severity, reason)
  }

  addChanged('server.port', initial.server.port, next.server.port, 'medium', 'Changes the S3 API listener address.')
  addChanged(
    'server.tls.enabled',
    initial.server.tls.enabled,
    next.server.tls.enabled,
    'medium',
    'Changes TLS behavior for the S3 API listener.'
  )
  addChanged(
    'server.tls.cert_file',
    initial.server.tls.cert_file,
    next.server.tls.cert_file,
    'medium',
    'Changes the TLS certificate used by the S3 API listener.'
  )
  addChanged(
    'server.tls.key_file',
    initial.server.tls.key_file,
    next.server.tls.key_file,
    'medium',
    'Changes the TLS private key used by the S3 API listener.'
  )
  if (next.server.max_connections > initial.server.max_connections) {
    addChanged(
      'server.max_connections',
      initial.server.max_connections,
      next.server.max_connections,
      'medium',
      'Increases the maximum concurrent TCP connections accepted by the S3 server.'
    )
  }
  if (next.server.max_requests > initial.server.max_requests) {
    addChanged(
      'server.max_requests',
      initial.server.max_requests,
      next.server.max_requests,
      'medium',
      'Increases the maximum in-flight S3 requests before SlowDown responses.'
    )
  }
  addChanged('s3.region', initial.s3.region, next.s3.region, 'medium', 'Changes the S3 region reported to clients.')
  if (next.s3.max_buckets_per_user > initial.s3.max_buckets_per_user) {
    addChanged(
      's3.max_buckets_per_user',
      initial.s3.max_buckets_per_user,
      next.s3.max_buckets_per_user,
      'medium',
      'Lets each User+ S3 user create more buckets, which spend wallet funds.'
    )
  }
  if (initial.s3.encrypt_new_buckets && !next.s3.encrypt_new_buckets) {
    addChanged(
      's3.encrypt_new_buckets',
      true,
      false,
      'medium',
      'Buckets that S3 clients create will not be encrypted and cannot be encrypted later.'
    )
  }

  addChanged(
    'filecoin.network',
    initial.filecoin.network,
    next.filecoin.network,
    'high',
    "Changing a bound database's network prevents startup; use a separate database for another network."
  )
  addChanged(
    'filecoin.rpc_url',
    initial.filecoin.rpc_url,
    next.filecoin.rpc_url,
    'medium',
    'Changes the Filecoin RPC endpoint used by background work.'
  )
  if (!initial.filecoin.allow_private_networks && next.filecoin.allow_private_networks) {
    addChanged(
      'filecoin.allow_private_networks',
      initial.filecoin.allow_private_networks,
      next.filecoin.allow_private_networks,
      'high',
      'Allows private-network URLs used for storage provider operations, retrieval, and diagnostics; enable only for trusted infrastructure.'
    )
  }
  addChanged(
    'filecoin.default_copies',
    initial.filecoin.default_copies,
    next.filecoin.default_copies,
    'medium',
    'Changes the default Filecoin replica target for buckets without their own replica policy.'
  )

  addChanged(
    'cache.dir',
    initial.cache.dir,
    next.cache.dir,
    'medium',
    'If the new path does not exist or points to an empty directory without a cache ID, restarting SynapS3 replaces the cache, invalidates the old ID, and cancels all incomplete multipart uploads.'
  )
  if (next.cache.max_size_gb < initial.cache.max_size_gb) {
    addChanged(
      'cache.max_size_gb',
      initial.cache.max_size_gb,
      next.cache.max_size_gb,
      'medium',
      'Reduces available cache capacity.'
    )
  }
  addChanged(
    'cache.eviction_policy',
    initial.cache.eviction_policy,
    next.cache.eviction_policy,
    'medium',
    'Changes local cache eviction behavior.'
  )
  addChanged(
    'cache.lru_high_watermark_percent',
    initial.cache.lru_high_watermark_percent,
    next.cache.lru_high_watermark_percent,
    'medium',
    'Changes when capacity-based cache eviction starts.'
  )
  addChanged(
    'cache.lru_low_watermark_percent',
    initial.cache.lru_low_watermark_percent,
    next.cache.lru_low_watermark_percent,
    'medium',
    'Changes when capacity-based cache eviction stops.'
  )

  if (next.worker.tasks.concurrency > initial.worker.tasks.concurrency) {
    addChanged(
      'worker.tasks.concurrency',
      initial.worker.tasks.concurrency,
      next.worker.tasks.concurrency,
      'medium',
      'Increases concurrent background work.'
    )
  }
  addChanged(
    'worker.tasks.poll_interval',
    initial.worker.tasks.poll_interval,
    next.worker.tasks.poll_interval,
    'medium',
    'Changes how often ready background work is checked.'
  )
  addChanged(
    'worker.tasks.lease_duration',
    initial.worker.tasks.lease_duration,
    next.worker.tasks.lease_duration,
    'medium',
    'Changes how quickly interrupted work can be recovered.'
  )
  if (next.worker.tasks.upload_concurrency > initial.worker.tasks.upload_concurrency) {
    addChanged(
      'worker.tasks.upload_concurrency',
      initial.worker.tasks.upload_concurrency,
      next.worker.tasks.upload_concurrency,
      'medium',
      'Increases concurrent uploads.'
    )
  }
  if (next.worker.tasks.commit_max_pieces > initial.worker.tasks.commit_max_pieces) {
    addChanged(
      'worker.tasks.commit_max_pieces',
      initial.worker.tasks.commit_max_pieces,
      next.worker.tasks.commit_max_pieces,
      'medium',
      'Registers more pieces in each signed storage request; providers may refuse requests that are too large.'
    )
  }

  if (next.worker.tasks.removal_max_pieces > initial.worker.tasks.removal_max_pieces) {
    addChanged(
      'worker.tasks.removal_max_pieces',
      initial.worker.tasks.removal_max_pieces,
      next.worker.tasks.removal_max_pieces,
      'medium',
      'Groups more removals in each transaction; providers may refuse requests that are too large.'
    )
  }

  for (const { field, from, to } of conflicts) {
    if (!changes.some((change) => change.field === field)) {
      addChanged(
        field,
        from,
        to,
        'medium',
        'This setting changed while you were editing. Saving replaces the current value.'
      )
    }
  }

  return changes
}

function pushRiskChange(
  changes: SettingsRiskChange[],
  metadata: Record<string, SettingsFieldMetadata>,
  envManaged: Record<string, string>,
  field: string,
  from: string | number | boolean,
  to: string | number | boolean,
  severity: SettingsRiskSeverity,
  reason: string
) {
  if (envManaged[field] || from === to) return
  changes.push({
    field,
    label: metadata[field]?.label ?? field,
    from: String(from),
    to: String(to),
    severity,
    reason,
  })
}
