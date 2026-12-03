import { fetchAPI } from './client'

export interface PortfolioPositionWeight {
  symbol: string
  name: string
  market: string
  asset_type?: 'stock' | 'etf' | string
  sector?: string
  weight: number
  market_value: number
  unrealized_pnl: number
  pnl_pct?: number | null
}

export interface PortfolioAlertDetail {
  code:
    | 'single_concentration'
    | 'hhi_concentration'
    | 'too_few_positions'
    | 'market_concentration'
    | 'sector_concentration'
    | 'cost_anomaly'
    | 'diluted_cost_stub'
    | string
  severity?: 'error' | 'warn' | 'info' | string
  weight?: number
  hhi?: number
  count?: number
  market?: string
  sector?: string
  name?: string
  symbol?: string
  cost_price?: number
  current_price?: number
  market_value?: number
}

export interface PortfolioAccountTotals {
  available_funds: number
  total_assets: number
  equity_ratio?: number | null
}

export interface PortfolioScoreBreakdownItem {
  code: string
  delta: number
  exposure_factor?: number
  name?: string
  weight?: number
  hhi?: number
  count?: number
  sector?: string
}

export interface PortfolioDiagnostics {
  position_count: number
  total_market_value: number
  hhi: number
  max_weight: number
  health_score?: number
  score_breakdown?: PortfolioScoreBreakdownItem[]
  equity_ratio?: number | null
  account_totals?: PortfolioAccountTotals
  by_market: Record<string, number>
  by_strategy: Record<string, number>
  by_asset_type?: Record<string, number>
  by_sector?: Record<string, number>
  position_weights?: PortfolioPositionWeight[]
  total_unrealized_pnl: number
  alerts: string[]
  alert_details?: PortfolioAlertDetail[]
}

export interface BenchmarkCurvePoint {
  date: string
  portfolio: number
  benchmark: number
}

export interface HighCorrelationPair {
  symbol_a: string
  name_a: string
  symbol_b: string
  name_b: string
  corr: number
}

export interface PortfolioBenchmark {
  empty?: boolean
  reason?: string
  portfolio_return?: number
  benchmark_return?: number
  excess_return?: number
  information_ratio?: number
  relative_drawdown?: number
  portfolio_max_drawdown?: number
  annualized_volatility?: number
  beta?: number | null
  win_rate_vs_benchmark?: number
  excluded?: string[]
  high_correlations?: HighCorrelationPair[]
  days?: number
  benchmark_code?: string
  benchmark_label?: string
  curve?: BenchmarkCurvePoint[]
}

export const portfolioApi = {
  /** 真实持仓组合诊断(集中度/分布/行业/资产类型/仓位敞口/风险分级)。 */
  diagnostics: () => fetchAPI<PortfolioDiagnostics>('/portfolio/diagnostics'),

  /** 组合 vs 基准(超额/信息比率/回撤/波动率/Beta/高相关性 + 归一化曲线)。 */
  benchmark: (params?: { days?: number; benchmark?: string }) =>
    fetchAPI<PortfolioBenchmark>(
      `/portfolio/benchmark?days=${params?.days ?? 60}&benchmark=${encodeURIComponent(params?.benchmark ?? '000300')}`,
      { timeoutMs: 60000 },
    ),

  /** 个股对组合收益的贡献(谁拖累/贡献)。 */
  attribution: (days = 60, benchmark = '000300') =>
    fetchAPI<{ items: AttributionItem[] }>(
      `/portfolio/attribution?days=${days}&benchmark=${encodeURIComponent(benchmark)}`,
      { timeoutMs: 60000 },
    ),

  /** 读取最近一次持久化的 AI 体检报告。 */
  latestAiReview: () => fetchAPI<PortfolioAiReview>('/portfolio/ai-review/latest'),

  /** 组合 AI 体检(叙述结论 + 调仓建议，跟随当前基准与周期)。 */
  aiReview: (params?: { model_id?: number; days?: number; benchmark?: string }) => {
    const qs = new URLSearchParams()
    if (params?.model_id != null) qs.set('model_id', String(params.model_id))
    if (params?.days != null) qs.set('days', String(params.days))
    if (params?.benchmark) qs.set('benchmark', params.benchmark)
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return fetchAPI<PortfolioAiReview>(`/portfolio/ai-review${suffix}`, { method: 'POST', timeoutMs: 60000 })
  },
}

export interface AttributionItem {
  symbol: string
  name: string
  market: string
  return_pct: number
  weight_pct: number
  contribution_pct: number
}

export interface PortfolioAiReview {
  empty?: boolean
  reason?: string
  content?: string
  created_at?: string
  days?: number
  benchmark_code?: string
  benchmark_label?: string
  stale?: boolean
  top?: AttributionItem[]
  worst?: AttributionItem[]
}
