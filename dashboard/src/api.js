async function req(method, path, body) {
  const r = await fetch(path, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : undefined,
    body: body ? JSON.stringify(body) : undefined,
  })
  const text = await r.text()
  const data = text ? JSON.parse(text) : null
  if (!r.ok) throw new Error((data && data.error) || `HTTP ${r.status}`)
  return data
}

export const api = {
  catalog: () => req('GET', '/api/catalog'),
  workers: () => req('GET', '/api/workers'),
  queries: () => req('GET', '/api/queries?limit=25'),
  query: (id) => req('GET', `/api/queries/${id}`),
  submit: (sql, joinStrategy) => req('POST', '/api/queries', { sql, joinStrategy }),
  explain: (sql, joinStrategy) => req('POST', '/api/explain', { sql, joinStrategy }),
  chaos: (worker, action, seconds) =>
    req('POST', `/api/workers/${encodeURIComponent(worker)}/chaos?action=${action}&seconds=${seconds}`),
  faults: () => req('GET', '/api/admin/faults'),
  dropAcks: (n) => req('POST', `/api/admin/faults?dropAcks=${n}`),
}
