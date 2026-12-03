import { useLayoutEffect, useRef, useState } from 'react'
import type { BenchmarkCurvePoint } from '@panwatch/api'
import { useTranslation } from 'react-i18next'
import { marketSignTextClass } from '@/lib/market-colors'

interface BenchChartProps {
  curve: BenchmarkCurvePoint[]
  height?: number
  className?: string
}

// 3 条内部参考线(均匀分布,非顶/底边框线)
const GRID_FRACS = [0.2, 0.5, 0.8]

function fmtPct(v: number): string {
  return `${v >= 0 ? '+' : ''}${v.toFixed(1)}%`
}

function BenchChartSvg({
  points,
  width,
  height,
  ariaLabel,
  labels,
}: {
  points: BenchmarkCurvePoint[]
  width: number
  height: number
  ariaLabel: string
  labels: { portfolio: string; benchmark: string; excess: string }
}) {
  const [hoverIdx, setHoverIdx] = useState<number | null>(null)
  const padLeft = 2
  const padRight = 40 // 预留右侧 % 刻度文字
  const padTop = 12
  const padBottom = 12
  const innerW = Math.max(10, width - padLeft - padRight)
  const innerH = Math.max(10, height - padTop - padBottom)

  const allVals: number[] = []
  for (const p of points) {
    allVals.push(p.portfolio, p.benchmark)
  }
  let min = Math.min(...allVals)
  let max = Math.max(...allVals)
  if (max - min < 1e-6) {
    max += 1
    min -= 1
  }

  const n = points.length
  const xAt = (i: number) => padLeft + (innerW * i) / (n - 1)
  const yAt = (v: number) => padTop + innerH - (innerH * (v - min)) / (max - min)

  const portfolioPts = points.map((p, i) => [xAt(i), yAt(p.portfolio)] as const)
  const benchmarkPts = points.map((p, i) => [xAt(i), yAt(p.benchmark)] as const)
  const portfolioAttr = portfolioPts.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(' ')
  const benchmarkAttr = benchmarkPts.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(' ')
  const [x0, y0] = portfolioPts[0]
  const [xN, yN] = portfolioPts[n - 1]
  const baseline = padTop + innerH
  const areaAttr = `${xAt(0).toFixed(1)},${baseline.toFixed(1)} ${portfolioAttr} ${xAt(n - 1).toFixed(1)},${baseline.toFixed(1)}`

  // 0% 盈亏参考线（净值 = 100 在可视区间内时绘制）
  const showZeroLine = min < 100 && max > 100
  const zeroY = showZeroLine ? yAt(100) : null

  const updateHoverByClientX = (clientX: number, rect: DOMRect) => {
    const relX = clientX - rect.left - padLeft
    const clamped = Math.max(0, Math.min(innerW, relX))
    const idx = Math.round((clamped / innerW) * (n - 1))
    setHoverIdx(Math.max(0, Math.min(n - 1, idx)))
  }

  const hovered = hoverIdx != null ? points[hoverIdx] : null
  const hoverX = hoverIdx != null ? xAt(hoverIdx) : 0
  const hoverPortY = hoverIdx != null ? portfolioPts[hoverIdx][1] : 0
  const hoverBenchY = hoverIdx != null ? benchmarkPts[hoverIdx][1] : 0
  const hoverPortPct = hovered ? hovered.portfolio - 100 : 0
  const hoverBenchPct = hovered ? hovered.benchmark - 100 : 0
  const hoverExcessPct = hoverPortPct - hoverBenchPct
  const placeLeft = hoverX > padLeft + innerW * 0.55

  return (
    <div className="relative select-none" style={{ width, height }}>
      <svg
        width={width}
        height={height}
        viewBox={`0 0 ${width} ${height}`}
        role="img"
        aria-label={ariaLabel}
        onMouseMove={(e) => updateHoverByClientX(e.clientX, e.currentTarget.getBoundingClientRect())}
        onMouseLeave={() => setHoverIdx(null)}
        onTouchMove={(e) => {
          const touch = e.touches[0]
          if (touch) updateHoverByClientX(touch.clientX, e.currentTarget.getBoundingClientRect())
        }}
        onTouchEnd={() => setHoverIdx(null)}
        className="cursor-crosshair"
      >
        <defs>
          <linearGradient id="benchchart-area" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor="hsl(var(--primary))" stopOpacity={0.22} />
            <stop offset="100%" stopColor="hsl(var(--primary))" stopOpacity={0} />
          </linearGradient>
        </defs>

        {/* 网格线 + 右侧 % 刻度(以曲线起点=100 为基准的累计收益率) */}
        {GRID_FRACS.map((frac) => {
          const y = padTop + innerH * frac
          const v = min + (max - min) * (1 - frac)
          const pctVal = v - 100
          const label = fmtPct(pctVal)
          return (
            <g key={frac}>
              <line
                x1={padLeft}
                x2={padLeft + innerW}
                y1={y}
                y2={y}
                stroke="hsl(var(--border))"
                strokeWidth={1}
                strokeDasharray="4 4"
              />
              <text
                x={padLeft + innerW + 6}
                y={y}
                dominantBaseline="middle"
                fontSize={10}
                fontFamily="ui-monospace, SFMono-Regular, Menlo, monospace"
                fill="hsl(var(--muted-foreground))"
              >
                {label}
              </text>
            </g>
          )
        })}

        {/* 0% 盈亏参考线 */}
        {zeroY != null && (
          <line
            x1={padLeft}
            x2={padLeft + innerW}
            y1={zeroY}
            y2={zeroY}
            stroke="hsl(var(--muted-foreground))"
            strokeOpacity={0.45}
            strokeWidth={1}
            strokeDasharray="2 3"
          />
        )}

        {/* 基准:虚线(中性色) */}
        <polyline
          points={benchmarkAttr}
          fill="none"
          stroke="hsl(var(--muted-foreground))"
          strokeWidth={1.5}
          strokeDasharray="5 4"
          strokeLinejoin="round"
          strokeLinecap="round"
        />

        {/* 组合:实线 + 浅面积(主角) */}
        <polygon points={areaAttr} fill="url(#benchchart-area)" stroke="none" />
        <polyline
          points={portfolioAttr}
          fill="none"
          stroke="hsl(var(--primary))"
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
        />

        {/* 两端点圆(组合线起止) */}
        <circle cx={x0} cy={y0} r={4} fill="hsl(var(--card))" />
        <circle cx={x0} cy={y0} r={2.5} fill="hsl(var(--primary))" />
        <circle cx={xN} cy={yN} r={4} fill="hsl(var(--card))" />
        <circle cx={xN} cy={yN} r={2.5} fill="hsl(var(--primary))" />

        {/* 悬停十字准星 + 双高亮圆点 */}
        {hovered && (
          <g pointerEvents="none">
            <line
              x1={hoverX}
              x2={hoverX}
              y1={padTop}
              y2={baseline}
              stroke="hsl(var(--foreground))"
              strokeOpacity={0.25}
              strokeWidth={1}
              strokeDasharray="3 3"
            />
            <circle cx={hoverX} cy={hoverBenchY} r={3.5} fill="hsl(var(--card))" stroke="hsl(var(--muted-foreground))" strokeWidth={1.5} />
            <circle cx={hoverX} cy={hoverPortY} r={4.5} fill="hsl(var(--card))" stroke="hsl(var(--primary))" strokeWidth={2} />
          </g>
        )}
      </svg>

      {/* 悬停浮层 Tooltip */}
      {hovered && (
        <div
          className="pointer-events-none absolute top-1.5 z-10 rounded-md border border-border/80 bg-popover/95 px-2 py-1.5 text-[10.5px] shadow-md backdrop-blur-sm"
          style={
            placeLeft
              ? { right: Math.max(padRight + 6, width - hoverX + 10) }
              : { left: Math.max(4, Math.min(width - 135, hoverX + 10)) }
          }
        >
          <div className="mb-0.5 font-mono text-[10px] text-muted-foreground">{hovered.date}</div>
          <div className="flex items-center justify-between gap-3">
            <span className="text-muted-foreground">{labels.portfolio}</span>
            <span className="font-mono font-medium text-foreground">{fmtPct(hoverPortPct)}</span>
          </div>
          <div className="flex items-center justify-between gap-3">
            <span className="text-muted-foreground">{labels.benchmark}</span>
            <span className="font-mono text-muted-foreground">{fmtPct(hoverBenchPct)}</span>
          </div>
          <div className="mt-0.5 flex items-center justify-between gap-3 border-t border-border/50 pt-0.5">
            <span className="text-muted-foreground">{labels.excess}</span>
            <span className={`font-mono font-medium ${marketSignTextClass(hoverExcessPct)}`}>{fmtPct(hoverExcessPct)}</span>
          </div>
        </div>
      )}
    </div>
  )
}

/**
 * 组合净值 vs 基准 双线图,无第三方图表库依赖。
 * 组合(primary)实线+浅面积、基准虚线(中性色)、0% 盈亏参考线、3条虚网格线 + 右侧 % 刻度、支持鼠标/触控十字准星与收益浮层。
 * 用容器 clientWidth(ResizeObserver 实测)而非 CSS 缩放渲染 SVG,保证轴文字/线宽不随宽度变化而变形。
 * curve 为空/有效点数 < 2 时不渲染(由上层负责展示"计算中"等占位文案)。
 */
export default function BenchChart({ curve, height = 150, className }: BenchChartProps) {
  const { t } = useTranslation('configuration')
  const containerRef = useRef<HTMLDivElement>(null)
  const [width, setWidth] = useState(0)

  useLayoutEffect(() => {
    const el = containerRef.current
    if (!el) return
    const update = () => setWidth(el.clientWidth)
    update()
    const ro = new ResizeObserver(update)
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  const points = (curve || []).filter(
    (p) => Number.isFinite(p.portfolio) && Number.isFinite(p.benchmark),
  )
  if (points.length < 2) return null

  return (
    <div ref={containerRef} className={className} style={{ width: '100%', height }}>
      {width > 0 && (
        <BenchChartSvg
          points={points}
          width={width}
          height={height}
          ariaLabel={t('dashboardRuntime.benchmarkChart')}
          labels={{
            portfolio: t('dashboard.benchTooltip.portfolio'),
            benchmark: t('dashboard.benchTooltip.benchmark'),
            excess: t('dashboard.benchTooltip.excess'),
          }}
        />
      )}
    </div>
  )
}
