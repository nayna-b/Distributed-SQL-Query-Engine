import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { api } from './api.js'
import { SAMPLES } from './samples.js'

const fmtBytes = (b) => {
  if (b == null) return '–'
  const u = ['B', 'KB', 'MB', 'GB']
  let i = 0
  let v = b
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++ }
  return `${v.toFixed(v < 10 && i > 0 ? 1 : 0)} ${u[i]}`
}
const fmtMs = (ms) => (ms == null ? '–' : ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${ms} ms`)
const fmtNum = (n) => (n == null ? '–' : Number(n).toLocaleString())
const fmtCell = (v, type) => {
  if (v == null) return <span className="null">NULL</span>
  if (type && type.startsWith('DECIMAL')) {
    const [i, f] = String(v).split('.')
    return `${Number(i).toLocaleString()}${f ? '.' + f : ''}`
  }
  if (typeof v === 'number') return v.toLocaleString()
  return String(v)
}

export default function App() {
  const [catalog, setCatalog] = useState(null)
  const [workers, setWorkers] = useState([])
  const [history, setHistory] = useState([])
  const [selected, setSelected] = useState(null)
  const [snap, setSnap] = useState(null)
  const [sql, setSql] = useState(SAMPLES[0].sql)
  const [strategy, setStrategy] = useState('AUTO')
  const [error, setError] = useState(null)
  const [explain, setExplain] = useState(null)
  const [busy, setBusy] = useState(false)
  const [pacing, setPacing] = useState(false)
  const [dropAcks, setDropAcks] = useState(0)
  const [openTask, setOpenTask] = useState(null)
  const [connected, setConnected] = useState(false)
  const selectedRef = useRef(null)
  selectedRef.current = selected

  const refreshWorkers = useCallback(() => api.workers().then(setWorkers).catch(() => {}), [])
  const refreshHistory = useCallback(() => api.queries().then(setHistory).catch(() => {}), [])
  const refreshSnap = useCallback((id) => {
    if (id == null) return
    api.query(id).then((s) => { if (selectedRef.current === id) setSnap(s) }).catch(() => {})
  }, [])

  // throttle snapshot refreshes driven by the event stream
  const pending = useRef(null)
  const scheduleSnap = useCallback(() => {
    if (pending.current) return
    pending.current = setTimeout(() => {
      pending.current = null
      refreshSnap(selectedRef.current)
      refreshWorkers()
    }, 120)
  }, [refreshSnap, refreshWorkers])

  useEffect(() => {
    api.catalog().then(setCatalog).catch(() => {})
    api.faults().then((f) => setDropAcks(f.dropAcks)).catch(() => {})
    refreshWorkers()
    refreshHistory().then(() => {})
    const es = new EventSource('/api/stream')
    es.onopen = () => setConnected(true)
    es.onerror = () => setConnected(false)
    es.addEventListener('event', (m) => {
      const ev = JSON.parse(m.data)
      if (ev.queryId === selectedRef.current) scheduleSnap()
      if (['FINISHED', 'QUERY_FAILED', 'SUBMITTED'].includes(ev.type)) refreshHistory()
      if (ev.type === 'ACK_DROPPED') api.faults().then((f) => setDropAcks(f.dropAcks))
    })
    es.addEventListener('tick', () => {
      refreshWorkers()
      const s = selectedRef.current
      if (s != null) refreshSnap(s)
    })
    return () => es.close()
  }, [refreshWorkers, refreshHistory, refreshSnap, scheduleSnap])

  useEffect(() => {
    if (history.length && selected == null) setSelected(history[0].query_id)
  }, [history, selected])
  useEffect(() => { setSnap(null); setOpenTask(null); refreshSnap(selected) }, [selected, refreshSnap])

  const run = async () => {
    setBusy(true); setError(null); setExplain(null)
    try {
      const r = await api.submit(sql, strategy)
      setSelected(r.queryId)
      refreshHistory()
    } catch (e) { setError(e.message) } finally { setBusy(false) }
  }
  const doExplain = async () => {
    setError(null)
    try { setExplain(await api.explain(sql, strategy)) } catch (e) { setError(e.message); setExplain(null) }
  }
  const togglePacing = async () => {
    const next = !pacing
    setPacing(next)
    await Promise.all(liveWorkers.map((w) => api.chaos(w.worker_id, 'PACE', next ? 2 : 0).catch(() => {})))
  }
  const liveWorkers = workers.filter((w) => w.heartbeat_age_ms < 15000)
  const trips = catalog?.tables?.find((t) => t.name === 'trips')

  return (
    <div className="app">
      <header>
        <div className="brand">
          <span className="logo">◆</span>
          <div>
            <h1>Distributed SQL Engine</h1>
            <div className="sub">Calcite front end · lease-based recovery · exactly-once result publication</div>
          </div>
        </div>
        <div className="hstats">
          <Stat label="Dataset" value={catalog?.datasetVersion ?? '…'} mono />
          <Stat label="Trips" value={fmtNum(trips?.rows)} />
          <Stat label="Partitions" value={trips?.rowGroups ?? '–'} />
          <Stat label="Live workers" value={workers.filter((w) => w.heartbeat_age_ms < 5000).length} />
          <span className={`dot ${connected ? 'ok' : 'bad'}`} title={connected ? 'live stream connected' : 'stream disconnected'} />
        </div>
      </header>

      <main>
        <section className="left">
          <div className="card editor">
            <div className="card-head">
              <h2>SQL</h2>
              <select onChange={(e) => { const s = SAMPLES[+e.target.value]; if (s) setSql(s.sql) }} defaultValue="0">
                {SAMPLES.map((s, i) => <option key={i} value={i}>{s.name}</option>)}
              </select>
            </div>
            <textarea spellCheck={false} value={sql} onChange={(e) => setSql(e.target.value)}
              onKeyDown={(e) => { if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') run() }} />
            <div className="row">
              <label className="inline">Join strategy
                <select value={strategy} onChange={(e) => setStrategy(e.target.value)}>
                  <option>AUTO</option><option>BROADCAST</option><option>PARTITIONED</option>
                </select>
              </label>
              <div className="grow" />
              <button className="ghost" onClick={doExplain}>Explain</button>
              <button className="primary" disabled={busy} onClick={run}>Run ⌘⏎</button>
            </div>
            {error && <div className="error">{error}</div>}
            {explain && <Explain e={explain} onClose={() => setExplain(null)} />}
          </div>

          {snap && <QueryPanel snap={snap} openTask={openTask} setOpenTask={setOpenTask} />}
        </section>

        <aside className="right">
          <div className="card">
            <div className="card-head"><h2>Workers</h2></div>
            <div className="chaos-global">
              <button className={pacing ? 'toggle on' : 'toggle'} onClick={togglePacing}
                title="Holds each task 2 s before scanning so you have time to click a fault (not counted in task metrics)">
                Demo pacing {pacing ? 'ON' : 'OFF'}
              </button>
              <button className={dropAcks ? 'toggle on warn' : 'toggle'}
                onClick={() => api.dropAcks(dropAcks ? 0 : 1).then((f) => setDropAcks(f.dropAcks))}
                title="The coordinator commits the next result, then drops the HTTP response">
                Drop next commit ACK {dropAcks ? `(armed)` : ''}
              </button>
            </div>
            {workers.length === 0 && <div className="muted">No workers have registered yet.</div>}
            {workers.map((w) => <WorkerCard key={w.worker_id} w={w} onChaos={(a, s) => api.chaos(w.worker_id, a, s).then(refreshWorkers)} />)}
          </div>

          <div className="card">
            <div className="card-head"><h2>Recent queries</h2></div>
            <div className="history">
              {history.map((q) => (
                <button key={q.query_id} className={`hq ${q.query_id === selected ? 'sel' : ''}`} onClick={() => setSelected(q.query_id)}>
                  <span className={`pill s-${q.state}`}>{q.state}</span>
                  <span className="qid">#{q.query_id}</span>
                  <span className="hsql">{q.sql_text.replace(/\s+/g, ' ').slice(0, 60)}</span>
                  <span className="hms">{q.elapsed_ms ? fmtMs(Math.round(q.elapsed_ms)) : ''}</span>
                </button>
              ))}
            </div>
          </div>
        </aside>
      </main>
    </div>
  )
}

function Stat({ label, value, mono }) {
  return <div className="stat"><div className="sl">{label}</div><div className={`sv ${mono ? 'mono' : ''}`}>{value}</div></div>
}

function workerStatus(w) {
  if (w.heartbeat_age_ms > 5000) return 'DEAD'
  if (w.chaos && w.chaos.startsWith('FROZEN')) return 'FROZEN'
  return w.state || 'IDLE'
}

function WorkerCard({ w, onChaos }) {
  const st = workerStatus(w)
  return (
    <div className={`worker w-${st}`}>
      <div className="wtop">
        <span className="wid">{w.worker_id}</span>
        <span className={`pill w-${st}`}>{st.replaceAll('_', ' ')}</span>
      </div>
      <div className="wmeta">
        <span>{w.current_task ? <>on <b>{w.current_task}</b> a{w.current_attempt}</> : 'waiting for work'}</span>
        <span>♥ {st === 'DEAD' ? `${Math.round(w.heartbeat_age_ms / 1000)}s ago` : `${w.heartbeat_age_ms} ms`}</span>
      </div>
      <div className="wmeta"><span>published {w.accepted_tasks} partitions</span>{w.chaos && <span className="chaos">{w.chaos}</span>}</div>
      <div className="wbtns">
        <button onClick={() => onChaos('PAUSE_BEFORE_COMMIT', 10)} title="Finish the current partition, then go silent for 10 s before reporting it">Pause before commit</button>
        <button onClick={() => onChaos('FREEZE', 10)} title="Stop-the-world for 10 s: no progress, no heartbeats">Freeze 10s</button>
        <button className="danger" onClick={() => onChaos('CRASH', 0)} title="Kill the worker process">Crash</button>
        <button className="ghost" onClick={() => onChaos('RESUME', 0)}>Resume</button>
      </div>
    </div>
  )
}

function Explain({ e, onClose }) {
  return (
    <div className="explain">
      <div className="card-head"><h3>Plan</h3><button className="ghost small" onClick={onClose}>close</button></div>
      <div className="kv"><span>Strategy</span><b>{e.strategy}</b>{e.strategyReason && <span className="muted"> — {e.strategyReason}</span>}</div>
      <div className="kv"><span>Stages</span><b>{e.stages}</b> · {e.stage1Tasks.length} stage-1 tasks</div>
      <div className="kv"><span>On workers</span>filter {e.workerPipeline.filter === 'null' ? 'none' : '✓'} · partial aggregate {e.workerPipeline.partialAggregate ? '✓' : '—'} · local top-N {e.workerPipeline.localTopN}</div>
      <div className="kv"><span>On coordinator</span>{e.coordinatorPostOps.map((o) => o.op).join(' → ') || 'merge only'}</div>
      <pre>{e.logicalPlan}</pre>
    </div>
  )
}

function QueryPanel({ snap, openTask, setOpenTask }) {
  const q = snap.query
  const tasks = snap.tasks || []
  const stages = useMemo(() => {
    const m = {}
    tasks.forEach((t) => { (m[t.stage] ||= []).push(t) })
    return m
  }, [tasks])
  const done = tasks.filter((t) => t.state === 'COMMITTED').length
  const retried = tasks.filter((t) => t.attempts.length > 1)
  const b = snap.breakdown || {}
  const task = tasks.find((t) => t.taskId === openTask)

  return (
    <>
      <div className="card">
        <div className="card-head">
          <h2>Query #{q.queryId}</h2>
          <span className={`pill s-${q.state}`}>{q.state}</span>
          <span className="tag">{q.strategy}</span>
          <div className="grow" />
          <span className="muted">{done}/{tasks.length} partitions published{q.stageCount > 1 ? ` · stage ${q.currentStage}/${q.stageCount}` : ''}</span>
        </div>
        {q.strategyReason && <div className="muted small">join: {q.strategyReason}</div>}
        <div className="progress"><div style={{ width: `${tasks.length ? (100 * done) / tasks.length : 0}%` }} /></div>
        {q.error && <div className="error">{q.error}</div>}

        {Object.entries(stages).map(([stage, ts]) => (
          <div key={stage} className="stage">
            <div className="stage-title">Stage {stage} · {ts[0].kind.toLowerCase()} · {ts.length} tasks</div>
            <div className="grid">
              {ts.map((t) => <TaskTile key={t.taskId} t={t} selected={t.taskId === openTask} onClick={() => setOpenTask(t.taskId === openTask ? null : t.taskId)} />)}
            </div>
          </div>
        ))}
        <Legend />
        {task && <TaskDetail t={task} />}
        {retried.length > 0 && !task && (
          <div className="callout">
            {retried.map((t) => <RetryStory key={t.taskId} t={t} onOpen={() => setOpenTask(t.taskId)} />)}
          </div>
        )}
      </div>

      <div className="card">
        <div className="card-head"><h2>Timeline</h2><span className="muted small">one lane per worker · bar = attempt</span></div>
        <Timeline snap={snap} onOpen={setOpenTask} />
      </div>

      {snap.result && (
        <div className="card">
          <div className="card-head"><h2>Result</h2><span className="muted">{snap.result.rows.length} rows · {fmtMs(b.totalMs)}</span></div>
          <ResultTable r={snap.result} />
        </div>
      )}

      <div className="two">
        <div className="card">
          <div className="card-head"><h2>Execution breakdown</h2></div>
          <Breakdown b={b} />
        </div>
        <div className="card">
          <div className="card-head"><h2>Events</h2></div>
          <Events events={snap.events || []} t0={q.submittedAt} />
        </div>
      </div>
    </>
  )
}

function TaskTile({ t, selected, onClick }) {
  const last = t.attempts[t.attempts.length - 1]
  const cls = t.state === 'COMMITTED' ? 'committed' : t.state === 'RUNNING' ? (last?.status === 'LEASE_EXPIRED' ? 'expired' : 'running') : 'pending'
  return (
    <button className={`tile ${cls} ${selected ? 'sel' : ''} ${t.attempts.length > 1 ? 'retried' : ''}`} onClick={onClick} title={t.description}>
      <div className="tp">p{t.partition}</div>
      <div className="tw">{t.state === 'COMMITTED' ? t.acceptedWorker : t.owner || '—'}</div>
      <div className="chips">
        {t.attempts.map((a) => <span key={a.attempt} className={`chip a-${a.status}`} title={`attempt ${a.attempt} on ${a.workerId}: ${a.status}`}>{a.attempt}</span>)}
      </div>
    </button>
  )
}

function Legend() {
  return (
    <div className="legend">
      <span><i className="sw pending" />pending</span>
      <span><i className="sw running" />running</span>
      <span><i className="sw expired" />lease expired</span>
      <span><i className="sw committed" />published</span>
      <span className="sep" />
      <span><i className="chip a-ACCEPTED" />accepted</span>
      <span><i className="chip a-REJECTED" />rejected</span>
      <span><i className="chip a-LEASE_EXPIRED" />expired</span>
      <span><i className="chip a-FAILED" />failed</span>
    </div>
  )
}

function RetryStory({ t, onOpen }) {
  const acc = t.attempts.find((a) => a.status === 'ACCEPTED')
  const others = t.attempts.filter((a) => a !== acc)
  return (
    <div className="story" onClick={onOpen}>
      <b>{t.taskId}</b> ran {t.attempts.length} times.{' '}
      {others.map((a) => (
        <span key={a.attempt}>Attempt {a.attempt} on {a.workerId} → <span className={`st a-${a.status}`}>{a.status.replace('_', ' ').toLowerCase()}</span>{a.summary ? ` (${a.summary})` : ''}. </span>
      ))}
      {acc && <span>Attempt {acc.attempt} on {acc.workerId} was <span className="st a-ACCEPTED">published</span>{acc.summary ? ` (${acc.summary})` : ''}. </span>}
      <span className="muted">It counts exactly once.</span>
    </div>
  )
}

function TaskDetail({ t }) {
  return (
    <div className="detail">
      <div className="card-head"><h3>{t.taskId}</h3><span className="muted">{t.description}</span></div>
      <table className="attempts">
        <thead><tr><th>Attempt</th><th>Worker</th><th>Status</th><th>Partial result</th><th>Rows</th><th>Read</th><th>Time</th><th>Output</th></tr></thead>
        <tbody>
          {t.attempts.map((a) => (
            <tr key={a.attempt}>
              <td>a{a.attempt}</td>
              <td>{a.workerId}</td>
              <td><span className={`st a-${a.status}`}>{a.status}</span>{a.reason && <div className="muted small">{a.reason}</div>}</td>
              <td className="mono small">{a.summary || '—'}</td>
              <td>{fmtNum(a.metrics?.rowsScanned)}</td>
              <td>{fmtBytes(a.metrics?.bytesRead)}</td>
              <td>{fmtMs(a.metrics?.elapsedMs)}</td>
              <td className="mono small">{a.outputRef}{t.acceptedAttempt === a.attempt ? ' ✓' : ''}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <div className="muted small">The final merge reads only <span className="mono">{t.acceptedOutput || '(not yet published)'}</span>.</div>
    </div>
  )
}

function Timeline({ snap, onOpen }) {
  const t0 = snap.query.submittedAt
  const now = Date.now()
  const bars = []
  snap.tasks.forEach((t) => t.attempts.forEach((a) => bars.push({ ...a, taskId: t.taskId, partition: t.partition, stage: t.stage })))
  const lanes = [...new Set(bars.map((b) => b.workerId))].sort()
  const end = Math.max(snap.query.finishedAt || 0, ...bars.map((b) => b.finishedAt || now), t0 + 100)
  const span = end - t0
  const pct = (x) => `${(100 * (x - t0)) / span}%`
  const ticks = 5
  return (
    <div className="timeline">
      {lanes.map((l) => (
        <div key={l} className="lane">
          <div className="lname">{l}</div>
          <div className="ltrack">
            {bars.filter((b) => b.workerId === l).map((b) => {
              const s = b.startedAt, f = b.finishedAt || (b.status === 'RUNNING' ? now : s + 50)
              return (
                <div key={b.taskId + b.attempt} className={`bar a-${b.status}`} onClick={() => onOpen(b.taskId)}
                  style={{ left: pct(s), width: `max(3px, calc(${pct(f)} - ${pct(s)}))` }}
                  title={`${b.taskId} attempt ${b.attempt}: ${b.status}${b.summary ? ' — ' + b.summary : ''}`}>
                  <span>{b.stage > 1 ? `s${b.stage}·` : ''}p{b.partition}</span>
                </div>
              )
            })}
          </div>
        </div>
      ))}
      <div className="axis">
        <div className="lname" />
        <div className="ltrack">
          {Array.from({ length: ticks + 1 }, (_, i) => (
            <span key={i} style={{ left: `${(100 * i) / ticks}%` }}>{fmtMs(Math.round((span * i) / ticks))}</span>
          ))}
        </div>
      </div>
    </div>
  )
}

function ResultTable({ r }) {
  return (
    <div className="tablewrap">
      <table className="result">
        <thead><tr>{r.columns.map((c, i) => <th key={i}>{c}<div className="ctype">{r.types[i]}</div></th>)}</tr></thead>
        <tbody>
          {r.rows.slice(0, 200).map((row, i) => (
            <tr key={i}>{row.map((v, j) => <td key={j} className={typeof v === 'number' || (r.types[j] || '').startsWith('DECIMAL') ? 'num' : ''}>{fmtCell(v, r.types[j])}</td>)}</tr>
          ))}
        </tbody>
      </table>
      {r.rows.length > 200 && <div className="muted small">showing 200 of {r.rows.length} rows</div>}
    </div>
  )
}

function Breakdown({ b }) {
  const parts = [
    ['Planning (Calcite)', b.planningMs],
    ['Distributed execution', b.executionMs != null && b.planningMs != null ? b.executionMs : null],
    ['Merge + ORDER BY/LIMIT', b.mergeMs],
  ]
  const total = b.totalMs || 1
  return (
    <div className="breakdown">
      <div className="bbar">
        {parts.map(([k, v], i) => v ? <div key={k} className={`seg seg${i}`} style={{ width: `${Math.max(2, (100 * v) / total)}%` }} title={`${k}: ${v} ms`} /> : null)}
      </div>
      <div className="blegend">{parts.map(([k, v], i) => <span key={k}><i className={`seg${i}`} />{k} <b>{fmtMs(v)}</b></span>)}</div>
      <dl>
        <dt>Total</dt><dd>{fmtMs(b.totalMs)}</dd>
        {(b.stages || []).map((s) => <React.Fragment key={s.stage}><dt>Stage {s.stage} wall</dt><dd>{fmtMs(s.wallMs)} · {s.tasks} tasks · slowest {fmtMs(s.slowestTaskMs)}</dd></React.Fragment>)}
        <dt>Attempts</dt><dd>{b.attempts} ({b.retries} retries, {b.rejectedAttempts} rejected, {b.expiredLeases} expired, {b.failedAttempts} failed)</dd>
        <dt>Rows scanned</dt><dd>{fmtNum(b.rowsScannedAccepted)} (accepted attempts)</dd>
        <dt>Bytes read</dt><dd>{fmtBytes(b.bytesReadAllAttempts)} (all attempts)</dd>
        <dt>Broadcast bytes</dt><dd>{fmtBytes(b.broadcastBytes)}</dd>
        <dt>Shuffle bytes</dt><dd>{fmtBytes(b.shuffleBytesRead)}</dd>
        <dt>Partial output</dt><dd>{fmtBytes(b.bytesWrittenAccepted)}</dd>
        <dt>Peak worker heap</dt><dd>{fmtBytes(b.peakWorkerHeapBytes)}</dd>
        <dt>Duplicate work</dt><dd>{fmtMs(b.wastedTaskMs)} of task time thrown away</dd>
      </dl>
      <div className="perworker">
        {(b.workers || []).map((w) => <div key={w.workerId}><span>{w.workerId}</span><b>{w.acceptedTasks}</b> tasks · {fmtMs(w.taskMs)}</div>)}
      </div>
    </div>
  )
}

function Events({ events, t0 }) {
  const ref = useRef(null)
  useEffect(() => { if (ref.current) ref.current.scrollTop = ref.current.scrollHeight }, [events.length])
  return (
    <div className="events" ref={ref}>
      {events.map((e) => (
        <div key={e.event_id} className={`ev e-${e.type}`}>
          <span className="et">+{fmtMs(e.ts - t0)}</span>
          <span className="ety">{e.type}</span>
          <span className="em">{e.message}</span>
        </div>
      ))}
    </div>
  )
}
