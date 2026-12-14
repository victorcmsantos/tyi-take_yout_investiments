import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { apiGet } from '../api'
import {
  FIXED_INCOME_SUGGESTIONS, PAD, PRESETS, brDate, correlation, daysBetween, drawMain, drawOverview,
  lb, lenLabel, mainSeries, mergeSeries, minEnd, moneyFormatter, num, pct, pp, rollingWindows, shift,
  shortName, signClass, simulate, startFor, ub, winStats, xirr,
} from '../lib/comparator'
import './ComparePage.css'

const seriesCache = new Map()
async function fetchSeries(symbol) {
  const key = symbol.toUpperCase()
  if (!seriesCache.has(key)) {
    const p = apiGet('/api/comparador/series', { symbol }).catch((err) => { seriesCache.delete(key); throw err })
    seriesCache.set(key, p)
  }
  return seriesCache.get(key)
}

function readParams(sp) {
  const ap = sp.get('ap')
  const [ini, mes] = ap ? ap.split('-').map((x) => Math.max(0, +x || 0)) : [10000, 1000]
  const unit = ['d', 'w', 'm', 'y'].includes(sp.get('u')) ? sp.get('u') : 'm'
  return {
    a: (sp.get('a') || 'BOVA11.SA').toUpperCase(),
    b: (sp.get('b') || 'CDI').toUpperCase(),
    len: Math.max(1, +sp.get('len') || 4),
    unit,
    end: sp.get('fim') || null,
    brl: sp.get('brl') === '1',
    ap: { on: Boolean(ap), ini, mes },
  }
}

function StatRow({ label, value, className = '' }) {
  return (
    <tr>
      <td>{label}</td>
      <td className={className}>{value}</td>
    </tr>
  )
}

export default function ComparePage() {
  const [searchParams, setSearchParams] = useSearchParams()
  const initial = useMemo(() => readParams(searchParams), []) // eslint-disable-line react-hooks/exhaustive-deps

  const [inputA, setInputA] = useState(initial.a)
  const [inputB, setInputB] = useState(initial.b)
  const [query, setQuery] = useState({ a: initial.a, b: initial.b })
  const [brl, setBrl] = useState(initial.brl)
  const [showDiff, setShowDiff] = useState(true)
  const [len, setLen] = useState(initial.len)
  const [unit, setUnit] = useState(initial.unit)
  const [ap, setAp] = useState(initial.ap)
  const [endDate, setEndDate] = useState(initial.end)
  const [data, setData] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [hover, setHover] = useState(-1)
  const [suggestions, setSuggestions] = useState([])
  const [themeTick, setThemeTick] = useState(0)

  const mainRef = useRef(null)
  const ovRef = useRef(null)
  const tipRef = useRef(null)
  const dragRef = useRef(false)

  /* ---------- carga ---------- */
  useEffect(() => {
    let alive = true
    setLoading(true)
    setError('')
    const jobs = [fetchSeries(query.a), fetchSeries(query.b)]
    if (brl) jobs.push(fetchSeries('BRL=X'))
    Promise.all(jobs)
      .then(([A, B, FX]) => { if (alive) setData({ A, B, FX: FX || null }) })
      .catch((err) => { if (alive) setError(err?.message || 'Falha ao carregar os dados.') })
      .finally(() => { if (alive) setLoading(false) })
    return () => { alive = false }
  }, [query, brl])

  const M = useMemo(() => {
    if (!data) return null
    const merged = mergeSeries(data.A, data.B, data.FX, brl)
    return merged.dates.length >= 2 ? merged : null
  }, [data, brl])

  const n = M ? M.dates.length : 0
  const firstEnd = useMemo(() => (M ? minEnd(M.dates, len, unit) : 0), [M, len, unit])
  const e = useMemo(() => {
    if (!M) return 0
    const raw = endDate ? ub(M.dates, endDate) - 1 : n - 1
    return Math.max(firstEnd, Math.min(n - 1, raw))
  }, [M, endDate, firstEnd, n])
  const s = M ? startFor(M.dates, e, len, unit) : 0
  const roll = useMemo(() => (M ? rollingWindows(M, len, unit, ap) : null), [M, len, unit, ap])
  const money = useMemo(() => moneyFormatter(M && M.curA === M.curB ? M.curA : ''), [M])
  const series = useMemo(() => (M ? mainSeries(M, s, e, ap, len, unit) : null), [M, s, e, ap, len, unit])

  /* ---------- endereço da página guarda o estado ---------- */
  useEffect(() => {
    if (!M) return
    const p = { a: query.a, b: query.b, len: String(len), u: unit, fim: M.dates[e] }
    if (brl) p.brl = '1'
    if (ap.on) p.ap = `${ap.ini}-${ap.mes}`
    setSearchParams(p, { replace: true })
  }, [M, e, query, len, unit, brl, ap, setSearchParams])

  /* ---------- navegação ---------- */
  const setEndIdx = useCallback((i) => {
    if (!M) return
    setEndDate(M.dates[Math.max(firstEnd, Math.min(n - 1, i))])
    setHover(-1)
  }, [M, firstEnd, n])

  const step = useCallback((code) => {
    if (!M) return
    if (code === 'end') { setEndDate(null); return }
    const neg = code.startsWith('-'), c = code.replace('-', '')
    const [k, u] = c === 'win' ? [len, unit] : [+c.slice(0, -1), c.slice(-1)]
    const d = shift(M.dates[e], neg ? -k : k, u)
    let i = neg ? ub(M.dates, d) - 1 : lb(M.dates, d)
    if (i === e) i += neg ? -1 : 1
    setEndIdx(i)
  }, [M, e, len, unit, setEndIdx])

  useEffect(() => {
    const onKey = (ev) => {
      const t = ev.target
      if ((t.tagName === 'INPUT' && t.type !== 'range') || t.tagName === 'SELECT' || t.tagName === 'TEXTAREA') return
      if (ev.key === 'ArrowLeft') { ev.preventDefault(); step(ev.shiftKey ? '-1m' : '-1w') }
      if (ev.key === 'ArrowRight') { ev.preventDefault(); step(ev.shiftKey ? '1m' : '1w') }
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [step])

  /* ---------- desenho ---------- */
  useEffect(() => {
    const obs = new MutationObserver(() => setThemeTick((t) => t + 1))
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ['data-theme'] })
    const onResize = () => setThemeTick((t) => t + 1)
    window.addEventListener('resize', onResize)
    return () => { obs.disconnect(); window.removeEventListener('resize', onResize) }
  }, [])

  useEffect(() => {
    if (!M || !series || !mainRef.current || !ovRef.current) return
    const pos = drawMain(mainRef.current, { M, s, e, series, apOn: ap.on, showDiff, hover, money })
    drawOverview(ovRef.current, { M, s, e })
    const tip = tipRef.current
    if (!tip) return
    if (!pos) { tip.style.display = 'none'; return }
    const k = hover - s
    tip.innerHTML = ap.on
      ? `<b>${brDate(M.dates[hover])}</b><br><span class="cmp-dot-a">●</span> ${query.a}: <b>${money.full(series.pa[k])}</b>`
        + `<br><span class="cmp-dot-b">●</span> ${query.b}: <b>${money.full(series.pb[k])}</b>`
        + `<br><span class="cmp-dot-d">●</span> Aportado: <b>${money.full(series.pd[k])}</b>`
      : `<b>${brDate(M.dates[hover])}</b><br><span class="cmp-dot-a">●</span> ${query.a}: <b>${pct(series.pa[k])}</b>`
        + `<br><span class="cmp-dot-b">●</span> ${query.b}: <b>${pct(series.pb[k])}</b>`
        + `<br><span class="cmp-dot-d">●</span> A − B: <b class="${signClass(series.pd[k])}">${pp(series.pd[k])}</b>`
    tip.style.display = 'block'
    const tw = tip.offsetWidth
    tip.style.left = `${pos.x + 14 + tw > pos.w ? pos.x - 14 - tw : pos.x + 14}px`
  }, [M, s, e, series, ap.on, showDiff, hover, money, themeTick, query])

  const onMainMove = (ev) => {
    if (!M) return
    const r = ev.currentTarget.getBoundingClientRect()
    const i = Math.round(s + ((ev.clientX - r.left - PAD.L) / (r.width - PAD.L - PAD.R)) * (e - s))
    setHover(Math.max(s, Math.min(e, i)))
  }
  const ovMove = (ev) => {
    const r = ev.currentTarget.getBoundingClientRect()
    const i = Math.round(((ev.clientX - r.left - PAD.L) / (r.width - PAD.L - PAD.R)) * (n - 1))
    setEndIdx(i + Math.round((e - s) / 2))
  }

  /* ---------- sugestões ---------- */
  useEffect(() => {
    const q = [inputA, inputB].find((v) => v && v !== query.a && v !== query.b) || ''
    if (q.trim().length < 2) return undefined
    const t = setTimeout(() => {
      apiGet('/api/comparador/search', { q: q.trim() }).then((list) => setSuggestions(list || [])).catch(() => {})
    }, 300)
    return () => clearTimeout(t)
  }, [inputA, inputB, query])

  const compare = (a = inputA, b = inputB) => {
    const A = a.trim().toUpperCase(), B = b.trim().toUpperCase()
    if (!A || !B) { setError('Informe os dois ativos.'); return }
    setInputA(A); setInputB(B)
    setQuery({ a: A, b: B })
  }
  const swap = () => compare(inputB, inputA)
  const onSymKey = (ev) => { if (ev.key === 'Enter') compare() }
  const setWindow = (l, u) => { setLen(l); setUnit(u) }
  const updateAp = (patch) => setAp((cur) => ({ ...cur, ...patch }))

  /* ---------- estatísticas ---------- */
  const stats = useMemo(() => {
    if (!M) return null
    const days = daysBetween(M.dates[s], M.dates[e])
    if (ap.on) {
      const a = simulate(M.dates, M.va, s, e, ap, len, unit, true)
      const b = simulate(M.dates, M.vb, s, e, ap, len, unit, true)
      return {
        mode: 'ap', days,
        a: { ...a, tir: xirr(M.dates, a.flows, e, a.val) },
        b: { ...b, tir: xirr(M.dates, b.flows, e, b.val) },
      }
    }
    const A = winStats(M.va, s, e), B = winStats(M.vb, s, e)
    const ann = (r) => (days >= 365 ? (1 + r) ** (365.25 / days) - 1 : null)
    return { mode: 'ret', days, A, B, annA: ann(A.ret), annB: ann(B.ret), corr: correlation(A.r, B.r, A.m, B.m) }
  }, [M, s, e, ap, len, unit])

  const currencyWarning = M && M.curA !== M.curB
    ? `Moedas diferentes (${M.curA} vs ${M.curB}) — marque "converter USD → BRL" para comparar na mesma moeda.`
    : ''
  const nameA = data ? shortName(data.A.name) : '', nameB = data ? shortName(data.B.name) : ''

  return (
    <section className="cmp-page">
      <header className="cmp-head">
        <h2>Comparador de ativos</h2>
        <p className="subtitle">Rentabilidade de um ativo contra outro numa janela de tempo que você escolhe e move pelo histórico.</p>
      </header>

      <div className="card cmp-controls">
        <div className="cmp-row">
          <input className="cmp-sym cmp-sym-a" list="cmp-dl" value={inputA} onChange={(ev) => setInputA(ev.target.value)}
            onKeyDown={onSymKey} placeholder="Ativo A" spellCheck={false} autoComplete="off" />
          <span className="cmp-vs">vs</span>
          <input className="cmp-sym cmp-sym-b" list="cmp-dl" value={inputB} onChange={(ev) => setInputB(ev.target.value)}
            onKeyDown={onSymKey} placeholder="Ativo B" spellCheck={false} autoComplete="off" />
          <button type="button" className="btn-primary" onClick={() => compare()} disabled={loading}>
            {loading ? 'Carregando…' : 'Comparar'}
          </button>
          <button type="button" className="btn-secondary" onClick={swap} title="Inverter A e B">⇄</button>
          <span className="cmp-sep" />
          <label className="cmp-chk"><input type="checkbox" checked={brl} onChange={(ev) => setBrl(ev.target.checked)} /> converter USD → BRL</label>
          {!ap.on && (
            <label className="cmp-chk"><input type="checkbox" checked={showDiff} onChange={(ev) => setShowDiff(ev.target.checked)} /> mostrar diferença A − B</label>
          )}
          <datalist id="cmp-dl">
            {suggestions.map((x) => <option key={x.symbol} value={x.symbol}>{`${x.name} · ${x.exchange} ${x.type}`}</option>)}
            {FIXED_INCOME_SUGGESTIONS.map(([v, l]) => <option key={v} value={v}>{`${l} · renda fixa`}</option>)}
          </datalist>
        </div>

        <div className="cmp-row">
          <span className="cmp-muted">Janela:</span>
          {PRESETS.map(([t, l, u]) => (
            <button key={t} type="button" className={`cmp-preset${len === l && unit === u ? ' is-on' : ''}`} onClick={() => setWindow(l, u)}>{t}</button>
          ))}
          <span className="cmp-sep" />
          <span className="cmp-muted">ou</span>
          <input type="number" min="1" className="cmp-num" value={len}
            onChange={(ev) => setLen(Math.max(1, Math.round(+ev.target.value || 1)))} />
          <select value={unit} onChange={(ev) => setUnit(ev.target.value)}>
            <option value="d">dias</option><option value="w">semanas</option><option value="m">meses</option><option value="y">anos</option>
          </select>
        </div>

        <div className="cmp-row">
          <label className="cmp-chk"><input type="checkbox" checked={ap.on} onChange={(ev) => updateAp({ on: ev.target.checked })} /> simular aportes mensais</label>
          {ap.on && (
            <>
              <span className="cmp-muted">inicial</span>
              <input type="number" min="0" step="100" className="cmp-money" value={ap.ini} onChange={(ev) => updateAp({ ini: Math.max(0, +ev.target.value || 0) })} />
              <span className="cmp-muted">+ por mês</span>
              <input type="number" min="0" step="100" className="cmp-money" value={ap.mes} onChange={(ev) => updateAp({ mes: Math.max(0, +ev.target.value || 0) })} />
              <span className="cmp-muted cmp-small">(mesmo valor e mesmas datas nos dois ativos)</span>
            </>
          )}
        </div>
      </div>

      {error && <p className="error">{error}</p>}
      {!error && M && (
        <p className="cmp-status">
          Histórico em comum: {brDate(M.dates[0])} a {brDate(M.dates[n - 1])} ({n} pregões).
          {currencyWarning && <span className="cmp-neg"> ⚠ {currencyWarning}</span>}
        </p>
      )}
      {!error && data && !M && <p className="error">Os dois ativos não têm datas em comum.</p>}

      {M && stats && (
        <>
          <div className="card cmp-chart-card">
            <div className="cmp-legend">
              <span><i className="cmp-sw-a" /><b>{query.a}</b> {nameA} ({M.curA})</span>
              <span><i className="cmp-sw-b" /><b>{query.b}</b> {nameB} ({M.curB})</span>
              {(ap.on || showDiff) && <span><i className="cmp-sw-d" />{ap.on ? 'Total aportado' : 'Diferença A − B'}</span>}
            </div>
            <div className="cmp-wrap">
              <canvas ref={mainRef} className="cmp-main" onMouseMove={onMainMove} onMouseLeave={() => setHover(-1)} />
              <div ref={tipRef} className="cmp-tip" />
            </div>
            <div className="cmp-row cmp-nav">
              <button type="button" className="btn-secondary" onClick={() => step('-win')} title="Janela anterior inteira">⏮</button>
              <button type="button" className="btn-secondary" onClick={() => step('-1m')} title="Voltar 1 mês">« mês</button>
              <button type="button" className="btn-secondary" onClick={() => step('-1w')} title="Voltar 1 semana (←)">‹ sem</button>
              <input type="range" className="cmp-range" min={firstEnd} max={n - 1} value={e} onChange={(ev) => setEndIdx(+ev.target.value)} />
              <button type="button" className="btn-secondary" onClick={() => step('1w')} title="Avançar 1 semana (→)">sem ›</button>
              <button type="button" className="btn-secondary" onClick={() => step('1m')} title="Avançar 1 mês">mês »</button>
              <button type="button" className="btn-secondary" onClick={() => step('win')} title="Próxima janela inteira">⏭</button>
              <button type="button" className="btn-secondary" onClick={() => step('end')} title="Ir para hoje">hoje</button>
            </div>
            <div className="cmp-winlbl">
              {brDate(M.dates[s])} → {brDate(M.dates[e])} · {Math.round(stats.days)} dias corridos, {e - s} pregões
            </div>
            <div className="cmp-hint">Arraste no histórico abaixo para mover a janela · ← → move 1 semana · Shift + ← → move 1 mês</div>
            <canvas ref={ovRef} className="cmp-ov"
              onPointerDown={(ev) => { dragRef.current = true; ev.currentTarget.setPointerCapture(ev.pointerId); ovMove(ev) }}
              onPointerMove={(ev) => { if (dragRef.current) ovMove(ev) }}
              onPointerUp={() => { dragRef.current = false }} />
          </div>

          <div className="cmp-stats">
            {stats.mode === 'ret' ? (
              <>
                {[[query.a, 'a', stats.A, stats.annA], [query.b, 'b', stats.B, stats.annB]].map(([sym, k, x, ann]) => (
                  <div key={k} className="card cmp-stat">
                    <h3 className={`cmp-title-${k}`}>{sym}</h3>
                    <div className={`cmp-big ${signClass(x.ret)}`}>{pct(x.ret)}</div>
                    <table><tbody>
                      {ann != null && <StatRow label="Ao ano" value={pct(ann)} className={signClass(ann)} />}
                      <StatRow label="Volatilidade (a.a.)" value={`${num(x.vol * 100, 1)}%`} />
                      <StatRow label="Queda máxima na janela" value={pct(x.mdd)} className="cmp-neg" />
                    </tbody></table>
                  </div>
                ))}
                <div className="card cmp-stat">
                  <h3>Diferença na janela</h3>
                  <div className={`cmp-big ${signClass(stats.A.ret - stats.B.ret)}`}>{pp(stats.A.ret - stats.B.ret)}</div>
                  <div className="cmp-muted cmp-sub">{stats.A.ret >= stats.B.ret ? query.a : query.b} rendeu mais</div>
                  <table><tbody>
                    {stats.annA != null && <StatRow label="Diferença ao ano" value={pp(stats.annA - stats.annB)} className={signClass(stats.annA - stats.annB)} />}
                    <StatRow label="Correlação diária" value={num(stats.corr, 2)} />
                  </tbody></table>
                </div>
              </>
            ) : (
              <>
                {[[query.a, 'a', stats.a], [query.b, 'b', stats.b]].map(([sym, k, x]) => {
                  const lucro = x.val - x.inv
                  return (
                    <div key={k} className="card cmp-stat">
                      <h3 className={`cmp-title-${k}`}>{sym}</h3>
                      <div className="cmp-big">{money.full(x.val)}</div>
                      <table><tbody>
                        <StatRow label={`Total aportado (${x.flows.length} aportes)`} value={money.full(x.inv)} />
                        <StatRow label="Lucro" value={money.signed(lucro)} className={signClass(lucro)} />
                        <StatRow label="Lucro sobre o aportado" value={pct(x.inv ? lucro / x.inv : 0)} className={signClass(lucro)} />
                        {x.tir != null && stats.days >= 180 && <StatRow label="TIR (ao ano)" value={pct(x.tir)} className={signClass(x.tir)} />}
                      </tbody></table>
                    </div>
                  )
                })}
                <div className="card cmp-stat">
                  <h3>Diferença no fim da janela</h3>
                  <div className={`cmp-big ${signClass(stats.a.val - stats.b.val)}`}>{money.signed(stats.a.val - stats.b.val)}</div>
                  <div className="cmp-muted cmp-sub">{stats.a.val >= stats.b.val ? query.a : query.b} terminou com mais</div>
                  <table><tbody>
                    <StatRow label="Em % do total aportado" value={pp(stats.a.inv ? (stats.a.val - stats.b.val) / stats.a.inv : 0)}
                      className={signClass(stats.a.val - stats.b.val)} />
                  </tbody></table>
                </div>
              </>
            )}
            {roll && (
              <div className="card cmp-stat">
                <h3>Todas as janelas de {lenLabel(len, unit)}{ap.on ? ', com aportes' : ''}</h3>
                <div className="cmp-big">{num((roll.wins / roll.tot) * 100, 0)}%</div>
                <div className="cmp-muted cmp-sub">
                  das {roll.tot} janelas desde {brDate(roll.since)} o <b className="cmp-title-a">{query.a}</b>
                  {ap.on ? ' terminou com mais dinheiro que o ' : ' ganhou do '}<b className="cmp-title-b">{query.b}</b>
                </div>
                <table><tbody>
                  <StatRow label={ap.on ? 'Diferença média (% do aportado)' : 'Diferença média'} value={pp(roll.avg)} className={signClass(roll.avg)} />
                  <StatRow label={<>Melhor p/ A <button type="button" className="cmp-jump" onClick={() => setEndIdx(roll.best.e)}>ir</button></>}
                    value={pp(roll.best.d)} className={signClass(roll.best.d)} />
                  <StatRow label={<>Melhor p/ B <button type="button" className="cmp-jump" onClick={() => setEndIdx(roll.worst.e)}>ir</button></>}
                    value={pp(roll.worst.d)} className={signClass(roll.worst.d)} />
                </tbody></table>
              </div>
            )}
          </div>
        </>
      )}

      <p className="cmp-note">
        Renda variável: retorno total do Yahoo Finance (preço ajustado por dividendos e desdobramentos). Ações da B3 usam o sufixo
        .SA (PETR4.SA, BOVA11.SA). Índices: ^BVSP, ^GSPC. Dólar: BRL=X. Bitcoin: BTC-USD.
        <br />
        Renda fixa (Banco Central, bruto sem IR): <b>CDI</b>, <b>SELIC</b>, <b>IPCA</b>, percentual do CDI como <b>110%CDI</b>,
        ou taxa acima como <b>CDI+2</b> e <b>IPCA+6</b>.
      </p>
    </section>
  )
}
