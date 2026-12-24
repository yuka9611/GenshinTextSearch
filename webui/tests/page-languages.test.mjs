import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import test from 'node:test'

const load = (global) => {
  const source = readFileSync(new URL('../src/utils/displayPreferences.js', import.meta.url), 'utf8')
    .replace(/^import .*$/m, '').replace(/export const /g, 'const ')
  return new Function('global', `${source}\nreturn { withResultLanguages, injectDisplayPreferences }`)(global)
}
const config = { resultLanguages: [1, 4], sourceLanguage: 1, isMale: 'both' }
const send = (cloudMode, languages) => {
  const api = load({ config, runtime: { cloudMode } })
  return api.injectDisplayPreferences({
    method: 'post', url: '/api/getQuestDialogues', data: api.withResultLanguages({ questId: 1 }, languages),
  }).data.displayPreferences
}

test('page languages override the default without dropping other preferences', () => {
  assert.deepEqual(send(true, [9, 6]), { resultLanguages: [9, 6], sourceLanguage: 1, isMale: 'both' })
  assert.deepEqual(send(false, [9, 6]), { resultLanguages: [9, 6] })
})

test('pages without a choice keep the configured default', () => {
  assert.deepEqual(send(true, undefined).resultLanguages, [1, 4])
  assert.equal(send(false, undefined), undefined)
})
