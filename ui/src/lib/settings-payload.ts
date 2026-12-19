import type { SettingsEditableConfig, SettingsUpdatePayload } from '../api/client'

export function buildSettingsPayload(
  form: SettingsEditableConfig,
  initial: SettingsEditableConfig,
  envManaged: Record<string, string>
): SettingsUpdatePayload {
  const include = (field: string) => !envManaged[field]
  const payload: SettingsUpdatePayload = {}

  payload.server = {}
  if (include('server.port')) payload.server.port = form.server.port
  if (include('server.max_connections')) payload.server.max_connections = form.server.max_connections
  if (include('server.max_requests')) payload.server.max_requests = form.server.max_requests
  if (include('server.read_stall_timeout')) payload.server.read_stall_timeout = form.server.read_stall_timeout
  if (include('server.write_stall_timeout')) payload.server.write_stall_timeout = form.server.write_stall_timeout
  payload.server.tls = {}
  if (include('server.tls.enabled')) payload.server.tls.enabled = form.server.tls.enabled
  if (include('server.tls.cert_file')) payload.server.tls.cert_file = form.server.tls.cert_file
  if (include('server.tls.key_file')) payload.server.tls.key_file = form.server.tls.key_file

  payload.s3 = {}
  if (include('s3.region')) payload.s3.region = form.s3.region
  if (include('s3.max_buckets_per_user')) payload.s3.max_buckets_per_user = form.s3.max_buckets_per_user
  if (include('s3.encrypt_new_buckets')) payload.s3.encrypt_new_buckets = form.s3.encrypt_new_buckets

  payload.filecoin = {}
  if (include('filecoin.network')) payload.filecoin.network = form.filecoin.network
  if (include('filecoin.rpc_url')) payload.filecoin.rpc_url = form.filecoin.rpc_url
  if (include('filecoin.default_copies')) payload.filecoin.default_copies = form.filecoin.default_copies
  if (include('filecoin.with_cdn')) payload.filecoin.with_cdn = form.filecoin.with_cdn
  if (include('filecoin.allow_private_networks'))
    payload.filecoin.allow_private_networks = form.filecoin.allow_private_networks
  payload.filecoin.upload_speed_test = {}
  if (include('filecoin.upload_speed_test.auto_scope'))
    payload.filecoin.upload_speed_test.auto_scope = form.filecoin.upload_speed_test.auto_scope
  if (include('filecoin.upload_speed_test.retest_interval'))
    payload.filecoin.upload_speed_test.retest_interval = form.filecoin.upload_speed_test.retest_interval
  payload.filecoin.observability = {}
  if (include('filecoin.observability.interval'))
    payload.filecoin.observability.interval = form.filecoin.observability.interval
  if (include('filecoin.observability.timeout'))
    payload.filecoin.observability.timeout = form.filecoin.observability.timeout
  if (include('filecoin.observability.concurrency'))
    payload.filecoin.observability.concurrency = form.filecoin.observability.concurrency

  payload.cache = {}
  if (include('cache.dir') && form.cache.dir !== initial.cache.dir) payload.cache.dir = form.cache.dir
  if (include('cache.max_size_gb')) payload.cache.max_size_gb = form.cache.max_size_gb
  if (include('cache.eviction_policy')) payload.cache.eviction_policy = form.cache.eviction_policy
  if (include('cache.lru_high_watermark_percent'))
    payload.cache.lru_high_watermark_percent = form.cache.lru_high_watermark_percent
  if (include('cache.lru_low_watermark_percent'))
    payload.cache.lru_low_watermark_percent = form.cache.lru_low_watermark_percent

  const tasks: NonNullable<NonNullable<SettingsUpdatePayload['worker']>['tasks']> = {}
  if (include('worker.tasks.concurrency')) tasks.concurrency = form.worker.tasks.concurrency
  if (include('worker.tasks.poll_interval')) tasks.poll_interval = form.worker.tasks.poll_interval
  if (include('worker.tasks.lease_duration')) tasks.lease_duration = form.worker.tasks.lease_duration
  if (include('worker.tasks.upload_concurrency')) tasks.upload_concurrency = form.worker.tasks.upload_concurrency
  if (include('worker.tasks.commit_max_pieces')) tasks.commit_max_pieces = form.worker.tasks.commit_max_pieces
  if (include('worker.tasks.commit_max_wait')) tasks.commit_max_wait = form.worker.tasks.commit_max_wait
  if (include('worker.tasks.removal_max_pieces')) tasks.removal_max_pieces = form.worker.tasks.removal_max_pieces
  if (include('worker.tasks.removal_max_wait')) tasks.removal_max_wait = form.worker.tasks.removal_max_wait
  if (include('worker.tasks.commit_max_backlog')) tasks.commit_max_backlog = form.worker.tasks.commit_max_backlog
  if (include('worker.tasks.commit_seal_on_cache_pressure'))
    tasks.commit_seal_on_cache_pressure = form.worker.tasks.commit_seal_on_cache_pressure
  payload.worker = { tasks }

  payload.logging = {}
  if (include('logging.level')) payload.logging.level = form.logging.level
  if (include('logging.format')) payload.logging.format = form.logging.format
  payload.logging.s3_access = {}
  if (include('logging.s3_access.enabled')) payload.logging.s3_access.enabled = form.logging.s3_access.enabled
  if (include('logging.s3_access.level')) payload.logging.s3_access.level = form.logging.s3_access.level

  return payload
}
