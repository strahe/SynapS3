import type {
  BucketStorageHealthSummary,
  ProviderProfile,
  SettingsEditableConfig,
  StorageDataSetSummary,
} from '../src/api/client'

export function baseConfig(): SettingsEditableConfig {
  return {
    server: {
      port: ':8080',
      max_connections: 4096,
      max_requests: 512,
      read_stall_timeout: '1m0s',
      write_stall_timeout: '1m0s',
      tls: {
        enabled: true,
        cert_file: '/certs/current.pem',
        key_file: '/certs/current.key',
      },
    },
    s3: {
      region: 'us-east-1',
      max_buckets_per_user: 10,
      encrypt_new_buckets: false,
    },
    filecoin: {
      network: 'calibration',
      rpc_url: 'https://api.calibration.node.glif.io/rpc/v1',
      with_cdn: false,
      allow_private_networks: false,
      default_copies: 2,
      anchor_provider_tier: 'approved',
      upload_speed_test: { auto_scope: 'trusted', retest_interval: '0s' },
      observability: { interval: '5m0s', timeout: '5s', concurrency: 8 },
    },
    cache: {
      dir: '/var/lib/synaps3/cache',
      max_size_gb: 100,
      eviction_policy: 'lru',
      lru_high_watermark_percent: 90,
      lru_low_watermark_percent: 80,
    },
    worker: {
      tasks: {
        concurrency: 12,
        poll_interval: '5s',
        lease_duration: '5m0s',
        upload_concurrency: 4,
        commit_max_pieces: 32,
        commit_max_wait: '30s',
        removal_max_pieces: 100,
        removal_max_wait: '30m',
        commit_seal_on_cache_pressure: false,
        commit_max_backlog: 256,
      },
    },
    logging: {
      level: 'info',
      format: 'text',
      s3_access: {
        enabled: true,
        level: 'info',
      },
    },
  }
}

export function dataSet(overrides: Partial<StorageDataSetSummary> = {}): StorageDataSetSummary {
  return {
    tx_hash: null,
    confirmed_tx_hash: null,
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

export function bucketHealth(overrides: Partial<BucketStorageHealthSummary> = {}): BucketStorageHealthSummary {
  return {
    status: 'available',
    reason_codes: [],
    stale: false,
    abnormal_data_sets: 0,
    affected_versions_capped: 0,
    affected_versions_cap: 200,
    affected_versions_exceeds_cap: false,
    ...overrides,
  }
}

export function savedProfile(providerID: string, name: string, location?: string): ProviderProfile {
  return {
    provider_id: providerID,
    name,
    description: '',
    service_provider_address: '',
    payee_address: '',
    active: true,
    approved: true,
    endorsed: false,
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
