import { useState } from 'react'
import { Link } from 'react-router-dom'
import 'chart.js/auto'
import { Line } from 'react-chartjs-2'
import StatePanel from '../components/StatePanel'
import PortfolioAiAnalysisCard from '../components/PortfolioAiAnalysisCard'
import { buildExportFilename, exportRowsAsCsv, exportTableAsPdf } from '../exporters'
import { useApiQuery } from '../hooks/useApiQuery'
import { formatCurrencyBRL, formatQuantity } from '../formatters'
import Trend from '../components/Trend'
import { emitAppToast } from '../toast'

function stakingTooltip(item) {
  const staking = item?.staking
  if (!staking) return ''
  const base = String(item?.ticker || '').split('-')[0] || 'unidades'
  const qty = formatQuantity(staking.reward_qty, { maxDigits: 8, fallback: '0' })
  const value = formatCurrencyBRL(staking.reward_value || 0)
  const apy = Number(staking.apy_pct || 0).toFixed(2)
  // Projecao: o valor real so e conhecido na conferencia manual (a corretora
  // nao expoe staking por API). Deixar a data da ancora visivel evita que um
  // numero estimado passe por medido.
  const anchor = staking.anchor_at ? ` | estimado desde ${staking.anchor_at}` : ''
  return `Recompensa de staking: +${qty} ${base} (${value}) | ${apy}% a.a.${anchor}`
}

const CATEGORY_META = [
  { key: 'br_stocks', label: 'Acoes BR' },
  { key: 'us_stocks', label: 'Acoes US' },
  { key: 'etfs', label: 'ETFs' },
  { key: 'crypto', label: 'Cripto' },
  { key: 'fiis', label: 'FIIs' },
]

const brl = (value) => formatCurrencyBRL(value, 'R$ 0,00')
const marketStatusLabel = (item) => (item?.market_data?.is_stale ? 'Desatualizado' : 'Atualizado')
const quantityDigitsByCategory = (categoryKey) => (
  categoryKey === 'br_stocks' || categoryKey === 'fiis' ? 0 : 4
)
const FII_TYPE_BY_TICKER = {
  BRCO11: 'Galpao',
  BTLG11: 'Galpao',
  GGRC11: 'Galpao',
  HGBS11: 'Shopping',
  HGRE11: 'Laje',
  HSAF11: 'Papel',
  JSRE11: 'Hibrido',
  KNCA11: 'Fiagro',
  KNRI11: 'Hibrido',
  MXRF11: 'Papel',
  RZTR11: 'Fiagro',
  SNAG11: 'Fiagro',
  VGIA11: 'Fiagro',
  VILG11: 'Galpao',
  VISC11: 'Shopping',
  XPML11: 'Shopping',
}

const normalizeText = (value) => String(value || '')
  .normalize('NFD')
  .replace(/[\u0300-\u036f]/g, '')
  .toLowerCase()

const fiiTypeLabel = (item) => {
  const ticker = String(item?.ticker || '').trim().toUpperCase()
  if (FII_TYPE_BY_TICKER[ticker]) return FII_TYPE_BY_TICKER[ticker]

  const text = normalizeText([item?.name, item?.sector].filter(Boolean).join(' '))

  if (text.includes('fiagro') || text.includes('agro') || text.includes('terra')) return 'Fiagro'
  if (
    text.includes('papel')
    || text.includes('recebiveis')
    || text.includes('credito')
    || text.includes('cri')
    || text.includes('cra')
    || text.includes('ativos financeiros')
  ) return 'Papel'
  if (text.includes('shopping') || text.includes('mall')) return 'Shopping'
  if (text.includes('logistica') || text.includes('galp')) return 'Galpao'
  if (
    text.includes('laje')
    || text.includes('escritorio')
    || text.includes('office')
    || text.includes('corporativo')
  ) return 'Laje'
  if (text.includes('hibrid') || text.includes('multigestao') || text.includes('diversificado')) return 'Hibrido'
  if (text.includes('hotel')) return 'Hotel'
  if (text.includes('hospital')) return 'Hospital'
  if (text.includes('residencial')) return 'Residencial'
  if (text.includes('imobili') || text.includes('real estate')) return 'Tijolo'

  return 'FII'
}

const BUCKET_META = [
  { key: 'increase', label: 'Parecem para aumentar', tone: 'up' },
  { key: 'hold', label: 'Parecem para segurar', tone: 'neutral' },
  { key: 'reduce', label: 'Merecem reduzir', tone: 'down' },
]
const DAILY_RANGE_OPTIONS = [
  { key: '30d', label: '30d' },
  { key: '90d', label: '90d' },
  { key: '180d', label: '180d' },
  { key: '1y', label: '1 ano' },
]

function buildVariableIncomeExportRows(items, categoryKey) {
  return items.map((item) => ([
    item.ticker,
    item.name,
    formatQuantity(item.shares, { maxDigits: quantityDigitsByCategory(categoryKey), fallback: '0' }),
    brl(item.price),
    brl(item.avg_price),
    brl(item.invested_value),
    brl(item.value),
    brl(item.total_incomes),
    brl(item.open_pnl_value),
    `${Number(item.open_pnl_pct || 0).toFixed(2)}%`,
    `${Number(item.weight || 0).toFixed(2)}%`,
    categoryKey === 'fiis' ? fiiTypeLabel(item) : marketStatusLabel(item),
  ]))
}

function PortfolioPage({ selectedPortfolioIds }) {
  const [dailyRange, setDailyRange] = useState('90d')
  const [sortBy, setSortBy] = useState('name')
  const [sortDir, setSortDir] = useState('asc')
  const [openGroups, setOpenGroups] = useState({})
  const [usCurrency, setUsCurrency] = useState('BRL')
  const {
    data: snapshot,
    loading,
    refreshing,
    error,
  } = useApiQuery('/api/portfolio/snapshot', {
    params: {
      portfolio_id: selectedPortfolioIds,
      sort_by: sortBy,
      sort_dir: sortDir,
    },
  })
  const {
    data: dailySeries = { labels: [], values: [], included_tickers: [], missing_tickers: [] },
    loading: dailyLoading,
    refreshing: dailyRefreshing,
    error: dailyError,
  } = useApiQuery('/api/charts/variable-income-value-daily', {
    params: {
      portfolio_id: selectedPortfolioIds,
      range: dailyRange,
    },
    initialData: { labels: [], values: [], included_tickers: [], missing_tickers: [] },
  })

  const toggleSort = (field) => {
    if (sortBy === field) {
      setSortDir((current) => (current === 'asc' ? 'desc' : 'asc'))
      return
    }
    setSortBy(field)
    setSortDir('desc')
  }

  const sortLabel = (label, field) => {
    if (sortBy !== field) return label
    return `${label} ${sortDir === 'asc' ? '↑' : '↓'}`
  }

  const exportVariableGroupCsv = (meta, items) => {
    exportRowsAsCsv(
      buildExportFilename('renda-variavel', meta.label, 'csv'),
      [
        'Ticker',
        'Nome',
        'Qtd',
        'Preco',
        'Preco medio',
        'Investido',
        'Total',
        'Proventos',
        'Aberto (R$)',
        'Aberto (%)',
        'Peso',
        meta.key === 'fiis' ? 'Tipo' : 'Status mercado',
      ],
      buildVariableIncomeExportRows(items, meta.key),
    )
  }

  const exportVariableGroupPdf = (meta, items, summary, groupWeight) => {
    const opened = exportTableAsPdf({
      documentTitle: buildExportFilename('renda-variavel', meta.label, 'pdf'),
      sectionTitle: `Renda variavel - ${meta.label}`,
      subtitle: `${items.length} ativo(s) exportado(s).`,
      summary: [
        { label: 'Patrimonio', value: brl(summary.total_value) },
        { label: 'Investido', value: brl(summary.invested_value) },
        { label: 'Aberto (R$)', value: brl(summary.open_pnl_value) },
        { label: 'Aberto (%)', value: `${Number(summary.open_pnl_pct || 0).toFixed(2)}%` },
        { label: 'Proventos mes atual', value: brl(summary.incomes_current_month) },
        { label: 'Proventos 3 meses', value: brl(summary.incomes_3m) },
        { label: 'Proventos 12 meses', value: brl(summary.incomes_12m) },
        { label: 'Proventos total', value: brl(summary.total_incomes) },
        { label: '% na carteira', value: `${Number(groupWeight || 0).toFixed(2)}%` },
      ],
      headers: [
        'Ticker',
        'Nome',
        'Qtd',
        'Preco',
        'Preco medio',
        'Investido',
        'Total',
        'Proventos',
        'Aberto (R$)',
        'Aberto (%)',
        'Peso',
        meta.key === 'fiis' ? 'Tipo' : 'Status mercado',
      ],
      rows: buildVariableIncomeExportRows(items, meta.key),
    })

    if (!opened) {
      emitAppToast({ severity: 'error', message: 'Nao foi possivel abrir a janela de impressao para exportar o PDF.' })
    }
  }

  const toggleGroup = (key) => {
    setOpenGroups((current) => ({ ...current, [key]: !current[key] }))
  }

  if (loading && !snapshot) {
    return (
      <StatePanel
        busy
        eyebrow="Renda variavel"
        title="Montando a visao consolidada da carteira"
        description="Buscando posicoes, consolidado e historico diario."
      />
    )
  }
  if (error) return <p className="error">{error}</p>
  if (!snapshot) {
    return (
      <StatePanel
        eyebrow="Renda variavel"
        title="Ainda nao ha dados para exibir"
        description="Selecione uma carteira com ativos ou lance uma transacao para destravar este resumo."
      />
    )
  }

  const tacticalSummary = snapshot.tactical_summary || {}
  const tacticalCounts = tacticalSummary.summary || {}
  const concentrationAlerts = tacticalSummary.concentration_alerts || []
  const thresholds = tacticalSummary.thresholds || {}
  const dailyLabels = Array.isArray(dailySeries?.labels) ? dailySeries.labels : []
  const dailyValues = Array.isArray(dailySeries?.values) ? dailySeries.values : []
  const hasDailyPoints = dailyValues.some((value) => Number.isFinite(Number(value)))
  const dailyChartData = {
    labels: dailyLabels,
    datasets: [
      {
        label: 'Valor estimado (R$)',
        data: dailyValues,
        borderColor: '#0f8a77',
        backgroundColor: 'rgba(15, 138, 119, 0.15)',
        fill: true,
        tension: 0.22,
        pointRadius: 0,
        pointHoverRadius: 3,
      },
    ],
  }
  const dailyChartOptions = {
    responsive: true,
    maintainAspectRatio: false,
    scales: {
      y: {
        ticks: {
          callback: (value) => brl(value),
        },
      },
    },
    plugins: {
      legend: { display: false },
    },
  }

  return (
    <section className="portfolio-page">
      <h1>Renda Variavel</h1>
      {refreshing && <p>Atualizando ordenacao...</p>}
      <div className="cards">
        <article className="card"><h3>Patrimonio</h3><p>{brl(snapshot.total_value)}</p></article>
        <article className="card"><h3>Investido</h3><p>{brl(snapshot.invested_value)}</p></article>
        <article className="card"><h3>Aberto (R$)</h3><p><Trend value={snapshot.open_pnl_value}>{brl(snapshot.open_pnl_value)}</Trend></p></article>
        <article className="card"><h3>Aberto (%)</h3><p><Trend value={snapshot.open_pnl_pct}>{snapshot.open_pnl_pct.toFixed(2)}%</Trend></p></article>
        <article className="card"><h3>Proventos mes atual</h3><p>{brl(snapshot.incomes_current_month)}</p></article>
        <article className="card"><h3>Proventos 3 meses</h3><p>{brl(snapshot.incomes_3m)}</p></article>
        <article className="card"><h3>Proventos 12 meses</h3><p>{brl(snapshot.incomes_12m)}</p></article>
        <article className="card"><h3>Proventos total</h3><p>{brl(snapshot.total_incomes)}</p></article>
      </div>

      <article className="card chart-card">
        <div className="chart-head-inline">
          <div>
            <h3>Valor da renda variavel (dia a dia)</h3>
            <p className="subtitle">Serie estimada em BRL usando cotacoes historicas e composicao atual da carteira.</p>
          </div>
          <label>
            Periodo
            <select value={dailyRange} onChange={(event) => setDailyRange(String(event.target.value || '90d'))}>
              {DAILY_RANGE_OPTIONS.map((item) => (
                <option key={item.key} value={item.key}>{item.label}</option>
              ))}
            </select>
          </label>
        </div>
        {(dailyLoading || dailyRefreshing) && <p className="subtitle">Atualizando grafico...</p>}
        {!dailyLoading && !dailyRefreshing && dailyError && <p className="error">{dailyError}</p>}
        {!dailyLoading && !dailyRefreshing && !dailyError && hasDailyPoints && (
          <div className="chart-canvas-wrap">
            <Line data={dailyChartData} options={dailyChartOptions} />
          </div>
        )}
        {!dailyLoading && !dailyRefreshing && !dailyError && !hasDailyPoints && (
          <StatePanel
            compact
            eyebrow="Historico diario"
            title="Sem serie suficiente neste periodo"
            description="Mude a janela do grafico ou aguarde mais sincronizacoes para ganhar contexto diario."
          />
        )}
        <small>
          Ativos com historico: {(dailySeries?.included_tickers || []).length}
          {(dailySeries?.missing_tickers || []).length > 0 ? ` | Sem historico: ${(dailySeries?.missing_tickers || []).length}` : ''}
        </small>
      </article>

      <article className="card detail-card portfolio-tactical-card portfolio-tactical-card-compact">
        <div className="analysis-head">
          <div>
            <h3>Resumo da carteira inteira</h3>
            <p className="subtitle">Leitura consolidada das posições com base no OpenClaw, preço atual, preço médio e peso na carteira.</p>
          </div>
        </div>

        <div className="analysis-metrics">
          <div className="analysis-metric">
            <span className="analysis-label">Aumentar</span>
            <strong className="up">{Number(tacticalCounts.increase_count || 0)}</strong>
          </div>
          <div className="analysis-metric">
            <span className="analysis-label">Segurar</span>
            <strong>{Number(tacticalCounts.hold_count || 0)}</strong>
          </div>
          <div className="analysis-metric">
            <span className="analysis-label">Reduzir</span>
            <strong className="down">{Number(tacticalCounts.reduce_count || 0)}</strong>
          </div>
        </div>

        <div className="portfolio-tactical-grid">
          {BUCKET_META.map((bucket) => {
            const items = tacticalSummary[bucket.key] || []
            return (
              <section key={bucket.key} className="portfolio-tactical-section">
                <div className="portfolio-tactical-head">
                  <span className={`analysis-pill ${bucket.tone}`}>{bucket.label}</span>
                </div>
                {items.length > 0 ? (
                  <div className="portfolio-tactical-list">
                    {items.slice(0, 5).map((item) => (
                      <article key={`${bucket.key}-${item.ticker}`} className="portfolio-tactical-item">
                        <div className="portfolio-tactical-item-head">
                          <Link to={`/ativo/${item.ticker}`}>{item.ticker}</Link>
                          <span className="meta-chip">{Number(item.weight || 0).toFixed(2)}%</span>
                        </div>
                        <p className="portfolio-tactical-item-title">{item.name}</p>
                        <p className="portfolio-tactical-item-meta">
                          Humor: <strong className={item.mood_key === 'positive' ? 'up' : (item.mood_key === 'negative' ? 'down' : '')}>{item.mood_label}</strong>
                          {' · '}
                          Sinal: <strong>{item.structured_action_label}</strong>
                        </p>
                        <p className="portfolio-tactical-item-meta">
                          Gap: <strong><Trend value={item.price_gap_pct}>{Number(item.price_gap_pct || 0).toFixed(2)}%</Trend></strong>
                          {' · '}
                          Aberto: <strong><Trend value={item.open_pnl_pct}>{Number(item.open_pnl_pct || 0).toFixed(2)}%</Trend></strong>
                        </p>
                      </article>
                    ))}
                  </div>
                ) : (
                  <p className="subtitle">Nenhum ativo nesta faixa agora.</p>
                )}
              </section>
            )
          })}

          <section className="portfolio-tactical-section">
            <div className="portfolio-tactical-head">
              <span className="analysis-pill down">Concentracao excessiva</span>
            </div>
            {concentrationAlerts.length > 0 ? (
              <div className="portfolio-tactical-list">
                {concentrationAlerts.map((alert, idx) => (
                  <article key={`${alert.kind}-${alert.ticker || alert.category || idx}`} className="portfolio-tactical-item">
                    <div className="portfolio-tactical-item-head">
                      {alert.ticker ? <Link to={`/ativo/${alert.ticker}`}>{alert.ticker}</Link> : <strong>{alert.label}</strong>}
                      <span className="meta-chip">{Number(alert.weight || 0).toFixed(2)}%</span>
                    </div>
                    {!alert.ticker && <p className="portfolio-tactical-item-title">{alert.label}</p>}
                    <p className="subtitle portfolio-tactical-item-rationale">{alert.detail}</p>
                  </article>
                ))}
              </div>
            ) : (
              <p className="subtitle">
                Sem alerta forte de concentracao usando os limites atuais de {Number(thresholds.single_position_weight_pct || 0).toFixed(0)}% por ativo e {Number(thresholds.category_weight_pct || 0).toFixed(0)}% por classe.
              </p>
            )}
          </section>
        </div>
      </article>

      <PortfolioAiAnalysisCard selectedPortfolioIds={selectedPortfolioIds} />

      <div className="accordion-wrap">
        {CATEGORY_META.map((meta) => {
          const items = snapshot.grouped_positions?.[meta.key] || []
          const summary = snapshot.group_summaries?.[meta.key] || {}
          const totalValue = Number(summary.total_value || 0)
          const groupWeight = snapshot.total_value > 0 ? (totalValue / snapshot.total_value) * 100 : 0
          const isOpen = !!openGroups[meta.key]
          // Acoes US: valores chegam em BRL (cotacao de hoje); o toggle divide pela
          // mesma cotacao para exibir em US$ nativo. Demais grupos ficam sempre em R$.
          const usdbrlRate = Number(snapshot?.usdbrl_rate || 0)
          const showUsd = meta.key === 'us_stocks' && usCurrency === 'USD'
          const money = (value) => (
            showUsd
              ? (usdbrlRate > 0 ? `US$ ${(Number(value || 0) / usdbrlRate).toFixed(2)}` : 'US$ --')
              : brl(value)
          )
          const openMoneyLabel = showUsd ? 'Aberto (US$)' : 'Aberto (R$)'

          return (
            <section key={meta.key} className="asset-group">
              <button
                type="button"
                className="asset-group-summary-btn"
                onClick={() => toggleGroup(meta.key)}
              >
                <div className="asset-group-summary">
                  <div>
                    <strong>{meta.label}</strong>
                    <small>{items.length} ativo(s)</small>
                  </div>
                  <div className="asset-group-metrics">
                    <div className="metric-item">
                      <span className="metric-label">Valor total</span>
                      <strong>{money(totalValue)}</strong>
                    </div>
                    <div className="metric-item">
                      <span className="metric-label">Variacao</span>
                      <strong>
                        <Trend value={summary.open_pnl_pct}>{Number(summary.open_pnl_pct || 0).toFixed(2)}%</Trend>
                      </strong>
                    </div>
                    <div className="metric-item">
                      <span className="metric-label">{openMoneyLabel}</span>
                      <strong>
                        <Trend value={summary.open_pnl_value}>{money(summary.open_pnl_value)}</Trend>
                      </strong>
                    </div>
                    <div className="metric-item">
                      <span className="metric-label">% na carteira</span>
                      <strong>{Number(groupWeight).toFixed(2)}%</strong>
                    </div>
                  </div>
                  <span className={`asset-group-chevron ${isOpen ? 'open' : ''}`}>⌄</span>
                </div>
              </button>

              {isOpen && (
                <>
                  <div className="group-export-actions">
                    {meta.key === 'us_stocks' && (
                      <div className="currency-toggle" role="group" aria-label="Moeda de exibicao">
                        <button
                          type="button"
                          className={`icon-btn ${usCurrency === 'BRL' ? 'active' : ''}`}
                          aria-pressed={usCurrency === 'BRL'}
                          onClick={() => setUsCurrency('BRL')}
                        >
                          R$
                        </button>
                        <button
                          type="button"
                          className={`icon-btn ${usCurrency === 'USD' ? 'active' : ''}`}
                          aria-pressed={usCurrency === 'USD'}
                          onClick={() => setUsCurrency('USD')}
                        >
                          US$
                        </button>
                        {usdbrlRate > 0 && (
                          <small className="currency-rate-hint">1 US$ = R$ {usdbrlRate.toFixed(2)}</small>
                        )}
                      </div>
                    )}
                    <button type="button" className="icon-btn" onClick={() => exportVariableGroupCsv(meta, items)}>
                      Exportar CSV
                    </button>
                    <button type="button" className="icon-btn" onClick={() => exportVariableGroupPdf(meta, items, summary, groupWeight)}>
                      Exportar PDF
                    </button>
                  </div>
                  <div className="cards">
                    <article className="card"><h3>Patrimonio</h3><p>{money(summary.total_value)}</p></article>
                    <article className="card"><h3>Investido</h3><p>{money(summary.invested_value)}</p></article>
                    <article className="card"><h3>{openMoneyLabel}</h3><p><Trend value={summary.open_pnl_value}>{money(summary.open_pnl_value)}</Trend></p></article>
                    <article className="card"><h3>Aberto (%)</h3><p><Trend value={summary.open_pnl_pct}>{Number(summary.open_pnl_pct || 0).toFixed(2)}%</Trend></p></article>
                    <article className="card"><h3>Proventos mes atual</h3><p>{money(summary.incomes_current_month)}</p></article>
                    <article className="card"><h3>Proventos 3 meses</h3><p>{money(summary.incomes_3m)}</p></article>
                    <article className="card"><h3>Proventos 12 meses</h3><p>{money(summary.incomes_12m)}</p></article>
                    <article className="card"><h3>Proventos total</h3><p>{money(summary.total_incomes)}</p></article>
                  </div>

                  <div className="table-wrap">
                    <table className="asset-table">
                      <thead>
                        <tr>
                          <th className="sticky-col sticky-col-ticker"><button type="button" className="th-sort-btn" onClick={() => toggleSort('ticker')}>{sortLabel('Ticker', 'ticker')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('name')}>{sortLabel('Nome', 'name')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('shares')}>{sortLabel('Qtd', 'shares')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('price')}>{sortLabel('Preco', 'price')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('avg_price')}>{sortLabel('Preco medio', 'avg_price')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('invested_value')}>{sortLabel('Investido', 'invested_value')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('value')}>{sortLabel('Total', 'value')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('total_incomes')}>{sortLabel('Proventos', 'total_incomes')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('open_pnl_value')}>{sortLabel(openMoneyLabel, 'open_pnl_value')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('open_pnl_pct')}>{sortLabel('Aberto (%)', 'open_pnl_pct')}</button></th>
                          <th><button type="button" className="th-sort-btn" onClick={() => toggleSort('weight')}>{sortLabel('Peso', 'weight')}</button></th>
                        </tr>
                      </thead>
                      <tbody>
                        {items.map((item) => (
                          <tr key={`${meta.key}-${item.ticker}`}>
                            <td className="sticky-col sticky-col-ticker">
                              <div className="market-data-cell">
                                <Link to={`/ativo/${item.ticker}`}>{item.ticker}</Link>
                                {meta.key === 'fiis' ? (
                                  <small className="fii-type-badge">
                                    {fiiTypeLabel(item)}
                                  </small>
                                ) : (
                                  <small className={item?.market_data?.is_stale ? 'market-data-badge stale' : 'market-data-badge live'}>
                                    {marketStatusLabel(item)}
                                  </small>
                                )}
                              </div>
                            </td>
                            <td>{item.name}</td>
                            <td>
                              <div className="qty-cell">
                                <span>{formatQuantity(item.shares, { maxDigits: quantityDigitsByCategory(meta.key), fallback: '0' })}</span>
                                {item.staking ? (
                                  <small className="staking-badge" title={stakingTooltip(item)}>
                                    {`+${formatQuantity(item.staking.reward_qty, { maxDigits: 4, fallback: '0' })} staking`}
                                  </small>
                                ) : null}
                              </div>
                            </td>
                            <td>{money(item.price)}</td>
                            <td>{money(item.avg_price)}</td>
                            <td>{money(item.invested_value)}</td>
                            <td>{money(item.value)}</td>
                            <td>{money(item.total_incomes)}</td>
                            <td><Trend value={item.open_pnl_value}>{money(item.open_pnl_value)}</Trend></td>
                            <td><Trend value={item.open_pnl_pct}>{Number(item.open_pnl_pct || 0).toFixed(2)}%</Trend></td>
                            <td>{Number(item.weight || 0).toFixed(2)}%</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </>
              )}
            </section>
          )
        })}
      </div>
    </section>
  )
}

export default PortfolioPage
