// Cálculos e desenho do Comparador de ativos (sem React).
// Séries: { dates: ['YYYY-MM-DD', ...], values: [...] } — valores de retorno total.

export const PRESETS = [
  ['1M', 1, 'm'], ['3M', 3, 'm'], ['4M', 4, 'm'], ['6M', 6, 'm'],
  ['1A', 1, 'y'], ['2A', 2, 'y'], ['3A', 3, 'y'], ['5A', 5, 'y'], ['10A', 10, 'y'],
]
export const UNITS = { d: ['dia', 'dias'], w: ['semana', 'semanas'], m: ['mês', 'meses'], y: ['ano', 'anos'] }
export const FIXED_INCOME_SUGGESTIONS = [
  ['CDI', 'CDI (100%)'], ['110%CDI', '110% do CDI'], ['CDI+2', 'CDI + 2% a.a.'],
  ['SELIC', 'Selic / Tesouro Selic'], ['IPCA', 'Inflação'], ['IPCA+6', 'IPCA + 6% a.a.'],
]

/* ---------- formatação ---------- */
export const pct = (v) => `${v > 0 ? '+' : ''}${(v * 100).toFixed(2).replace('.', ',')}%`
export const pp = (v) => `${v > 0 ? '+' : ''}${(v * 100).toFixed(2).replace('.', ',')} p.p.`
export const num = (v, d = 2) => v.toFixed(d).replace('.', ',')
export const brDate = (d) => `${d.slice(8, 10)}/${d.slice(5, 7)}/${d.slice(0, 4)}`
export const signClass = (v) => (v > 0 ? 'cmp-pos' : v < 0 ? 'cmp-neg' : '')
export const shortName = (t) => (t && t.length > 34 ? `${t.slice(0, 32).trim()}…` : t || '')
export const lenLabel = (len, unit) => `${len} ${UNITS[unit][len === 1 ? 0 : 1]}`

export function moneyFormatter(currency) {
  const prefix = currency === 'BRL' ? 'R$ ' : currency === 'USD' ? 'US$ ' : ''
  const full = (v) => prefix + v.toLocaleString('pt-BR', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
  const compact = new Intl.NumberFormat('pt-BR', { notation: 'compact', maximumFractionDigits: 1 })
  return {
    full,
    signed: (v) => (v > 0 ? '+' : v < 0 ? '−' : '') + full(Math.abs(v)),
    compact: (v) => prefix + compact.format(v),
  }
}

/* ---------- datas ---------- */
export function shift(ds, n, unit) {
  const d = new Date(`${ds}T00:00:00Z`)
  if (unit === 'd') d.setUTCDate(d.getUTCDate() + n)
  else if (unit === 'w') d.setUTCDate(d.getUTCDate() + 7 * n)
  else {
    const months = unit === 'y' ? 12 * n : n
    const day = d.getUTCDate()
    d.setUTCDate(1)
    d.setUTCMonth(d.getUTCMonth() + months)
    const last = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0)).getUTCDate()
    d.setUTCDate(Math.min(day, last))
  }
  return d.toISOString().slice(0, 10)
}
// primeiro índice com a[i] >= x
export function lb(a, x) { let lo = 0, hi = a.length; while (lo < hi) { const m = (lo + hi) >> 1; if (a[m] < x) lo = m + 1; else hi = m } return lo }
// primeiro índice com a[i] > x
export function ub(a, x) { let lo = 0, hi = a.length; while (lo < hi) { const m = (lo + hi) >> 1; if (a[m] <= x) lo = m + 1; else hi = m } return lo }
export const daysBetween = (a, b) => (Date.parse(b) - Date.parse(a)) / 864e5

/* ---------- séries ---------- */
function convertToBrl(series, fx) {
  if (!fx || series.currency !== 'USD') return { dates: series.dates, values: series.values }
  const dates = [], values = []
  let j = 0, last = null
  for (let i = 0; i < series.dates.length; i++) {
    while (j < fx.dates.length && fx.dates[j] <= series.dates[i]) { last = fx.values[j]; j++ }
    if (last != null) { dates.push(series.dates[i]); values.push(series.values[i] * last) }
  }
  return { dates, values }
}

export const currencyOf = (series, brl) => (brl && series.currency === 'USD' ? 'BRL' : series.currency)

// junta A e B só nas datas em comum (convertendo USD→BRL se pedido)
export function mergeSeries(A, B, fx, brl) {
  const a = convertToBrl(A, brl ? fx : null), b = convertToBrl(B, brl ? fx : null)
  const mb = new Map()
  b.dates.forEach((d, i) => mb.set(d, b.values[i]))
  const dates = [], va = [], vb = []
  a.dates.forEach((d, i) => {
    const v = mb.get(d)
    if (v != null) { dates.push(d); va.push(a.values[i]); vb.push(v) }
  })
  return { dates, va, vb, curA: currencyOf(A, brl), curB: currencyOf(B, brl) }
}

export const startFor = (dates, e, len, unit) => Math.max(0, ub(dates, shift(dates[e], -len, unit)) - 1)
export const minEnd = (dates, len, unit) => Math.min(dates.length - 1, lb(dates, shift(dates[0], len, unit)))

/* ---------- estatísticas ---------- */
export function winStats(v, s, e) {
  let peak = v[s], mdd = 0
  const r = []
  for (let i = s + 1; i <= e; i++) {
    if (v[i] > peak) peak = v[i]
    mdd = Math.min(mdd, v[i] / peak - 1)
    r.push(Math.log(v[i] / v[i - 1]))
  }
  const m = r.reduce((acc, x) => acc + x, 0) / (r.length || 1)
  const vol = Math.sqrt((r.reduce((acc, x) => acc + (x - m) ** 2, 0) / Math.max(1, r.length - 1)) * 252)
  return { ret: v[e] / v[s] - 1, mdd, vol, r, m }
}

export function correlation(a, b, ma, mb) {
  let sab = 0, saa = 0, sbb = 0
  for (let i = 0; i < a.length; i++) { const x = a[i] - ma, y = b[i] - mb; sab += x * y; saa += x * x; sbb += y * y }
  return saa && sbb ? sab / Math.sqrt(saa * sbb) : 0
}

// datas dos aportes: mesmo dia do mês da data inicial (ou 1º pregão depois), antes do fim da janela
export function contributionDays(dates, s, e, len, unit) {
  const d = dates[s], y = +d.slice(0, 4), m = +d.slice(5, 7) - 1, day = +d.slice(8, 10)
  const out = [s]
  const maxK = unit === 'y' ? len * 12 : unit === 'm' ? len : Infinity
  for (let k = 1; k < maxK; k++) {
    const yy = y + Math.floor((m + k) / 12), mm = (m + k) % 12
    const last = new Date(Date.UTC(yy, mm + 1, 0)).getUTCDate()
    const i = lb(dates, `${yy}-${String(mm + 1).padStart(2, '0')}-${String(Math.min(day, last)).padStart(2, '0')}`)
    if (i >= e) break
    if (i > out[out.length - 1]) out.push(i)
  }
  return out
}

// inicial + 1º aporte no início da janela, depois 1 aporte por mês; compra cotas ao preço do dia
export function simulate(dates, v, s, e, ap, len, unit, curve = false) {
  const days = contributionDays(dates, s, e, len, unit)
  let units = 0, inv = 0
  if (!curve) {
    days.forEach((i, k) => { const amt = (k ? 0 : ap.ini) + ap.mes; units += amt / v[i]; inv += amt })
    return { val: units * v[e], inv }
  }
  const flows = [], vals = [], invs = []
  let k = 0
  for (let i = s; i <= e; i++) {
    if (i === days[k]) {
      const amt = (k ? 0 : ap.ini) + ap.mes
      k++
      if (amt > 0) { units += amt / v[i]; inv += amt; flows.push([i, amt]) }
    }
    vals.push(units * v[i]); invs.push(inv)
  }
  return { val: units * v[e], inv, flows, vals, invs }
}

// TIR anualizada dos aportes (bisseção)
export function xirr(dates, flows, e, val) {
  if (!flows.length || val <= 0) return null
  const t0 = Date.parse(dates[flows[0][0]]), yr = 31557600000
  const cf = flows.map(([i, a]) => [(Date.parse(dates[i]) - t0) / yr, -a])
  cf.push([(Date.parse(dates[e]) - t0) / yr, val])
  const f = (r) => cf.reduce((acc, [t, a]) => acc + a / (1 + r) ** t, 0)
  let lo = -0.99, hi = 10
  if (f(lo) * f(hi) > 0) return null
  for (let k = 0; k < 200; k++) { const mid = (lo + hi) / 2; if (f(lo) * f(mid) <= 0) hi = mid; else lo = mid }
  return (lo + hi) / 2
}

// todas as janelas do mesmo tamanho no histórico: em quantas A venceu B
export function rollingWindows(M, len, unit, ap) {
  const { dates, va, vb } = M, n = dates.length
  const first = minEnd(dates, len, unit)
  if (first >= n - 1 && shift(dates[n - 1], -len, unit) < dates[0]) return null
  let s = 0, wins = 0, tot = 0, sum = 0, best = null, worst = null
  for (let e = first; e < n; e++) {
    const sd = shift(dates[e], -len, unit)
    while (s + 1 < n && dates[s + 1] <= sd) s++
    let d
    if (ap.on) {
      const a = simulate(dates, va, s, e, ap, len, unit), b = simulate(dates, vb, s, e, ap, len, unit)
      if (!a.inv) continue
      d = (a.val - b.val) / a.inv
    } else d = va[e] / va[s] - vb[e] / vb[s]
    tot++; sum += d; if (d > 0) wins++
    if (!best || d > best.d) best = { d, e }
    if (!worst || d < worst.d) worst = { d, e }
  }
  return tot ? { wins, tot, avg: sum / tot, best, worst, since: dates[first] } : null
}

/* ---------- desenho ---------- */
export const PAD = { L: 66, R: 16, T: 12, B: 28 }

function niceTicks(mn, mx, cnt = 6) {
  const span = mx - mn || 1
  let st = 10 ** Math.floor(Math.log10(span / cnt))
  const er = span / cnt / st
  st *= er >= 7.5 ? 10 : er >= 3.5 ? 5 : er >= 1.5 ? 2 : 1
  const out = []
  for (let v = Math.ceil(mn / st) * st; v <= mx + st * 1e-9; v += st) out.push(+v.toFixed(10))
  return { ticks: out, st }
}

function prepCanvas(c) {
  const dpr = window.devicePixelRatio || 1, w = c.clientWidth, h = c.clientHeight
  if (c.width !== Math.round(w * dpr) || c.height !== Math.round(h * dpr)) { c.width = Math.round(w * dpr); c.height = Math.round(h * dpr) }
  const ctx = c.getContext('2d')
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  ctx.clearRect(0, 0, w, h)
  const st = getComputedStyle(c)
  const col = (n) => st.getPropertyValue(n).trim()
  return { ctx, w, h, col }
}

// séries do gráfico principal (retorno % ou patrimônio com aportes)
export function mainSeries(M, s, e, ap, len, unit) {
  const { dates, va, vb } = M
  if (ap.on) {
    const a = simulate(dates, va, s, e, ap, len, unit, true), b = simulate(dates, vb, s, e, ap, len, unit, true)
    return { pa: a.vals, pb: b.vals, pd: a.invs }
  }
  const pa = [], pb = [], pd = []
  for (let i = s; i <= e; i++) { const x = va[i] / va[s] - 1, y = vb[i] / vb[s] - 1; pa.push(x); pb.push(y); pd.push(x - y) }
  return { pa, pb, pd }
}

export function drawMain(c, { M, s, e, series, apOn, showDiff, hover, money }) {
  const { ctx, w, h, col } = prepCanvas(c)
  const { dates } = M, { pa, pb, pd } = series
  let mn = 0, mx = 0
  for (const arr of showDiff || apOn ? [pa, pb, pd] : [pa, pb]) for (const v of arr) { if (v < mn) mn = v; if (v > mx) mx = v }
  const pad = (mx - mn) * 0.06 || 0.01
  mn -= pad; mx += pad
  const X = (i) => PAD.L + ((i - s) / Math.max(1, e - s)) * (w - PAD.L - PAD.R)
  const Y = (v) => PAD.T + ((mx - v) / (mx - mn)) * (h - PAD.T - PAD.B)
  const { ticks, st } = niceTicks(mn, mx)
  ctx.font = '11px Manrope, -apple-system, sans-serif'
  ctx.textBaseline = 'middle'
  for (const t of ticks) {
    const y = Y(t)
    ctx.strokeStyle = t === 0 ? col('--cmp-zero') : col('--cmp-grid')
    ctx.lineWidth = t === 0 ? 1.4 : 1
    ctx.beginPath(); ctx.moveTo(PAD.L, y); ctx.lineTo(w - PAD.R, y); ctx.stroke()
    ctx.fillStyle = col('--cmp-muted'); ctx.textAlign = 'right'
    ctx.fillText(apOn ? money.compact(t) : `${t > 0 ? '+' : ''}${(t * 100).toFixed(st * 100 < 1 ? 1 : 0).replace('.', ',')}%`, PAD.L - 8, y)
  }
  const span = daysBetween(dates[s], dates[e]), nl = Math.max(2, Math.floor((w - PAD.L - PAD.R) / 95))
  ctx.textAlign = 'center'; ctx.textBaseline = 'top'; ctx.fillStyle = col('--cmp-muted')
  for (let k = 0; k <= nl; k++) {
    const i = Math.round(s + ((e - s) * k) / nl), d = dates[i]
    const lbl = span > 730 ? `${d.slice(5, 7)}/${d.slice(0, 4)}` : `${d.slice(8, 10)}/${d.slice(5, 7)}/${d.slice(2, 4)}`
    ctx.fillText(lbl, Math.min(w - PAD.R - 22, Math.max(PAD.L + 22, X(i))), h - PAD.B + 8)
  }
  const line = (arr, color, wd, dash) => {
    ctx.strokeStyle = color; ctx.lineWidth = wd; ctx.setLineDash(dash || []); ctx.lineJoin = 'round'
    ctx.beginPath()
    arr.forEach((v, k) => { const x = X(s + k), y = Y(v); if (k) ctx.lineTo(x, y); else ctx.moveTo(x, y) })
    ctx.stroke(); ctx.setLineDash([])
  }
  if (apOn) line(pd, col('--cmp-d'), 1.5, [5, 4])
  else if (showDiff) {
    ctx.globalAlpha = 0.12; ctx.fillStyle = col('--cmp-d'); ctx.beginPath(); ctx.moveTo(X(s), Y(0))
    pd.forEach((v, k) => ctx.lineTo(X(s + k), Y(v)))
    ctx.lineTo(X(e), Y(0)); ctx.fill(); ctx.globalAlpha = 1
    line(pd, col('--cmp-d'), 1.3, [4, 3])
  }
  line(pb, col('--cmp-b'), 2)
  line(pa, col('--cmp-a'), 2)
  if (hover >= s && hover <= e) {
    const k = hover - s, x = X(hover)
    ctx.strokeStyle = col('--cmp-zero'); ctx.lineWidth = 1
    ctx.beginPath(); ctx.moveTo(x, PAD.T); ctx.lineTo(x, h - PAD.B); ctx.stroke()
    for (const [v, c2] of [[pa[k], col('--cmp-a')], [pb[k], col('--cmp-b')]]) {
      ctx.fillStyle = c2; ctx.beginPath(); ctx.arc(x, Y(v), 3.5, 0, 7); ctx.fill()
    }
    return { x, w }
  }
  return null
}

export function drawOverview(c, { M, s, e }) {
  const { ctx, w, h, col } = prepCanvas(c)
  const { va, vb, dates } = M, N = dates.length
  const la = (i) => Math.log(va[i] / va[0]), lbv = (i) => Math.log(vb[i] / vb[0])
  let mn = 0, mx = 0
  for (let i = 0; i < N; i++) { const a = la(i), b = lbv(i); mn = Math.min(mn, a, b); mx = Math.max(mx, a, b) }
  const T = 6, B = 18
  const X = (i) => PAD.L + (i / (N - 1)) * (w - PAD.L - PAD.R)
  const Y = (v) => T + ((mx - v) / (mx - mn || 1)) * (h - T - B)
  ctx.fillStyle = col('--cmp-win'); ctx.fillRect(X(s), T - 4, Math.max(2, X(e) - X(s)), h - T - B + 8)
  ctx.strokeStyle = col('--cmp-winbd'); ctx.lineWidth = 1.5; ctx.strokeRect(X(s), T - 4, Math.max(2, X(e) - X(s)), h - T - B + 8)
  const stp = Math.max(1, Math.floor(N / (w * 1.5)))
  for (const [f, c2] of [[lbv, col('--cmp-b')], [la, col('--cmp-a')]]) {
    ctx.strokeStyle = c2; ctx.lineWidth = 1.2; ctx.beginPath()
    for (let i = 0; i < N; i += stp) { if (i) ctx.lineTo(X(i), Y(f(i))); else ctx.moveTo(X(i), Y(f(i))) }
    ctx.lineTo(X(N - 1), Y(f(N - 1))); ctx.stroke()
  }
  ctx.font = '10px Manrope, -apple-system, sans-serif'; ctx.textAlign = 'center'; ctx.textBaseline = 'top'
  const y0 = +dates[0].slice(0, 4), y1 = +dates[N - 1].slice(0, 4)
  const every = Math.max(1, Math.ceil((y1 - y0 + 1) / ((w - PAD.L - PAD.R) / 45)))
  for (let y = y0 + 1; y <= y1; y++) {
    if ((y - y0) % every) continue
    const i = lb(dates, `${y}-01-01`)
    if (i < N) {
      ctx.fillStyle = col('--cmp-grid'); ctx.fillRect(X(i), T, 1, h - T - B)
      ctx.fillStyle = col('--cmp-muted'); ctx.fillText(String(y), X(i), h - B + 4)
    }
  }
  ctx.fillStyle = col('--cmp-muted'); ctx.textAlign = 'right'; ctx.textBaseline = 'middle'
  ctx.fillText('histórico', PAD.L - 8, (h - B) / 2)
}
