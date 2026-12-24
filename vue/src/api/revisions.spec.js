import { afterEach, expect, it, vi } from 'vitest'
import { manageApi } from './api'

afterEach(() => vi.unstubAllGlobals())

function stubAPI() {
  const fetch = vi.fn(async () => ({ ok: true, text: async () => '{"code":0,"data":true}' }))
  vi.stubGlobal('fetch', fetch)
  return fetch
}

it('sends the existing document and revision without losing ID precision', async () => {
  const fetch = stubAPI()
  await manageApi.uploadDocument({
    file: new File(['new'], 'policy.txt'),
    documentId: '9007199254740993',
    knowledgeBaseId: '22',
    baseRevision: 3,
    autoBuild: true
  })
  const [url, { body }] = fetch.mock.calls[0]
  expect(url).toMatch(/\/manage\/document\/upload$/)
  const meta = await new Promise((resolve, reject) => {
    const reader = new FileReader()
    reader.onload = () => resolve(JSON.parse(reader.result))
    reader.onerror = reject
    reader.readAsText(body.get('meta'))
  })
  expect(meta).toMatchObject({ documentId: '9007199254740993', baseRevision: '3', autoBuild: true })
})

it('sends both target and expected active release when switching', async () => {
  const fetch = stubAPI()
  const payload = { documentId: '99', taskId: '23', expectedTaskId: '42' }
  await manageApi.activateDocumentIndex(payload)
  const [url, { body }] = fetch.mock.calls[0]
  expect(url).toMatch(/\/manage\/document\/index\/activate$/)
  expect(JSON.parse(body)).toEqual(payload)
})
