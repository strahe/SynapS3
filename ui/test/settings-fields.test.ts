import assert from 'node:assert/strict'
import { test } from 'vitest'
import { changeSetting, tabs } from '../src/features/settings/fields'
import { baseConfig } from './fixtures'

const defaults = {
  filecoin_rpc_urls: { calibration: 'https://calibration.example', mainnet: 'https://mainnet.example' },
}

test.each([
  { rpc: defaults.filecoin_rpc_urls.calibration, expected: defaults.filecoin_rpc_urls.mainnet },
  { rpc: '', expected: defaults.filecoin_rpc_urls.mainnet },
  { rpc: 'https://custom.example', expected: 'https://custom.example' },
  { rpc: defaults.filecoin_rpc_urls.calibration, managed: true, expected: defaults.filecoin_rpc_urls.calibration },
])('network changes only replace editable default endpoints ($rpc, managed=$managed)', ({ rpc, managed, expected }) => {
  const config = baseConfig()
  config.filecoin.rpc_url = rpc
  const network = tabs.flatMap((tab) => tab.fields).find((field) => field.field === 'filecoin.network')
  assert.ok(network)
  changeSetting(config, network, 'mainnet', {
    writable: true,
    defaults,
    env_managed: managed ? { 'filecoin.rpc_url': 'SYNAPS3_FILECOIN_RPC_URL' } : {},
  })

  assert.equal(config.filecoin.network, 'mainnet')
  assert.equal(config.filecoin.rpc_url, expected)
})
