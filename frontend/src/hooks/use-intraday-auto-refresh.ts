import { useEffect, useRef } from 'react'

/** A 股交易所本地时区（上交所 / 深交所 / 北交所）。 */
const CN_EXCHANGE_TIMEZONE = 'Asia/Shanghai'

/** 判断当前交易所本地时间是否处于 A 股盘中（含 09:15 起盘前预热与收盘后 2 分钟扫尾）。 */
export function isCnIntradayRefreshWindow(
  now: Date = new Date(),
  exchangeTimeZone: string = CN_EXCHANGE_TIMEZONE,
): boolean {
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: exchangeTimeZone,
      weekday: 'short',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
    }).formatToParts(now)
    const map: Record<string, string> = {}
    for (const p of parts) map[p.type] = p.value
    const wd = map.weekday || ''
    if (wd === 'Sat' || wd === 'Sun') return false
    const hh = Number(map.hour ?? -1)
    const mm = Number(map.minute ?? -1)
    if (!Number.isFinite(hh) || !Number.isFinite(mm)) return false
    const mins = hh * 60 + mm
    // 早盘 09:15-11:32、午盘 13:00-15:02
    return (mins >= 9 * 60 + 15 && mins <= 11 * 60 + 32) || (mins >= 13 * 60 && mins <= 15 * 60 + 2)
  } catch {
    return false
  }
}

/**
 * 盘中静默自动刷新 Hook：
 * - 仅在 A 股盘中时段且页面可见时按 `intervalMs`（默认 30 秒）自动触发；
 * - 切到后台标签页自动暂停，切回时若已超过周期则立即补刷一次；
 * - 使用 ref 持有最新回调，避免频繁重建定时器。
 */
export function useIntradayAutoRefresh(
  onRefresh: () => void | Promise<void>,
  options: { enabled?: boolean; intervalMs?: number } = {},
) {
  const { enabled = true, intervalMs = 30_000 } = options
  const cbRef = useRef(onRefresh)
  cbRef.current = onRefresh
  const lastRunRef = useRef<number>(Date.now())

  useEffect(() => {
    if (!enabled || intervalMs <= 0) return

    const tick = () => {
      if (typeof document !== 'undefined' && document.visibilityState !== 'visible') return
      if (!isCnIntradayRefreshWindow()) return
      lastRunRef.current = Date.now()
      void cbRef.current()
    }

    const timer = window.setInterval(tick, intervalMs)

    const onVisibilityChange = () => {
      if (document.visibilityState !== 'visible') return
      if (!isCnIntradayRefreshWindow()) return
      if (Date.now() - lastRunRef.current >= intervalMs) {
        lastRunRef.current = Date.now()
        void cbRef.current()
      }
    }

    document.addEventListener('visibilitychange', onVisibilityChange)
    return () => {
      window.clearInterval(timer)
      document.removeEventListener('visibilitychange', onVisibilityChange)
    }
  }, [enabled, intervalMs])
}
