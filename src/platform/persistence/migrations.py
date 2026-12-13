"""Versioned database migrations for PanWatch."""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from src.platform.persistence.news_keys import (
    content_signature,
    contents_duplicate,
    has_similar_title,
    news_title_key,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Migration:
    version: int
    name: str
    runner: Callable[[Connection], None]

    @property
    def checksum(self) -> str:
        try:
            body = inspect.getsource(self.runner)
        except Exception:
            body = self.name
        raw = f"{self.version}:{self.name}:{body}".encode("utf-8")
        return hashlib.sha256(raw).hexdigest()


def _has_table(conn: Connection, table: str) -> bool:
    row = conn.execute(
        text(
            """
SELECT name
FROM sqlite_master
WHERE type='table' AND name=:table
LIMIT 1
"""
        ),
        {"table": table},
    ).first()
    return bool(row)


def _has_column(conn: Connection, table: str, column: str) -> bool:
    if not _has_table(conn, table):
        return False
    rows = conn.execute(text(f"PRAGMA table_info({table})")).fetchall()
    for r in rows:
        # PRAGMA table_info schema: cid, name, type, notnull, dflt_value, pk
        if len(r) > 1 and str(r[1]) == column:
            return True
    return False


def _add_column_if_missing(conn: Connection, table: str, column: str, sql: str) -> None:
    if not _has_table(conn, table):
        return
    if not _has_column(conn, table, column):
        conn.execute(text(sql))


def _create_index_if_missing(conn: Connection, name: str, sql: str) -> None:
    row = conn.execute(
        text(
            """
SELECT name
FROM sqlite_master
WHERE type='index' AND name=:name
LIMIT 1
"""
        ),
        {"name": name},
    ).first()
    if not row:
        conn.execute(text(sql))


def _ensure_schema_table(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS schema_migrations (
  version INTEGER PRIMARY KEY,
  name TEXT NOT NULL,
  checksum TEXT NOT NULL,
  applied_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  success INTEGER NOT NULL DEFAULT 0,
  error TEXT DEFAULT ''
)
"""
        )
    )


def _m101_agent_config_kind(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "agent_configs",
        "kind",
        "ALTER TABLE agent_configs ADD COLUMN kind TEXT DEFAULT 'workflow'",
    )
    _add_column_if_missing(
        conn,
        "agent_configs",
        "visible",
        "ALTER TABLE agent_configs ADD COLUMN visible INTEGER DEFAULT 1",
    )
    _add_column_if_missing(
        conn,
        "agent_configs",
        "lifecycle_status",
        "ALTER TABLE agent_configs ADD COLUMN lifecycle_status TEXT DEFAULT 'active'",
    )
    _add_column_if_missing(
        conn,
        "agent_configs",
        "replaced_by",
        "ALTER TABLE agent_configs ADD COLUMN replaced_by TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "agent_configs",
        "display_order",
        "ALTER TABLE agent_configs ADD COLUMN display_order INTEGER DEFAULT 0",
    )


def _m102_backfill_agent_kind(conn: Connection) -> None:
    if not _has_table(conn, "agent_configs"):
        return

    conn.execute(
        text(
            """
UPDATE agent_configs
SET kind = 'workflow'
WHERE kind IS NULL OR TRIM(kind) = ''
"""
        )
    )
    conn.execute(
        text(
            """
UPDATE agent_configs
SET kind = 'capability',
    visible = 0,
    lifecycle_status = 'deprecated',
    replaced_by = CASE
      WHEN name = 'news_digest' THEN 'premarket_outlook,daily_report,intraday_monitor'
      WHEN name = 'chart_analyst' THEN 'intraday_monitor,daily_report,premarket_outlook'
      ELSE replaced_by
    END,
    enabled = 0,
    schedule = ''
WHERE name IN ('news_digest', 'chart_analyst')
"""
        )
    )
    conn.execute(
        text(
            """
UPDATE agent_configs
SET kind = 'workflow',
    visible = 1,
    lifecycle_status = 'active',
    replaced_by = ''
WHERE name IN ('premarket_outlook', 'intraday_monitor', 'daily_report')
"""
        )
    )
    conn.execute(
        text(
            """
UPDATE agent_configs
SET display_name = '收盘复盘'
WHERE name = 'daily_report'
  AND (display_name IS NULL OR TRIM(display_name) = '' OR display_name = '盘后日报')
"""
        )
    )
    conn.execute(
        text(
            """
UPDATE agent_configs
SET display_order = CASE name
  WHEN 'premarket_outlook' THEN 10
  WHEN 'intraday_monitor' THEN 20
  WHEN 'daily_report' THEN 30
  WHEN 'news_digest' THEN 110
  WHEN 'chart_analyst' THEN 120
  ELSE display_order
END
"""
        )
    )


def _m103_agent_run_observability(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "agent_runs",
        "trace_id",
        "ALTER TABLE agent_runs ADD COLUMN trace_id TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "agent_runs",
        "trigger_source",
        "ALTER TABLE agent_runs ADD COLUMN trigger_source TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "agent_runs",
        "notify_attempted",
        "ALTER TABLE agent_runs ADD COLUMN notify_attempted INTEGER DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "agent_runs",
        "notify_sent",
        "ALTER TABLE agent_runs ADD COLUMN notify_sent INTEGER DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "agent_runs",
        "context_chars",
        "ALTER TABLE agent_runs ADD COLUMN context_chars INTEGER DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "agent_runs",
        "model_label",
        "ALTER TABLE agent_runs ADD COLUMN model_label TEXT DEFAULT ''",
    )


def _m104_history_kind_snapshot(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "analysis_history",
        "agent_kind_snapshot",
        "ALTER TABLE analysis_history ADD COLUMN agent_kind_snapshot TEXT DEFAULT ''",
    )

    if not _has_table(conn, "analysis_history"):
        return

    conn.execute(
        text(
            """
UPDATE analysis_history
SET agent_kind_snapshot = CASE
  WHEN agent_name IN ('news_digest', 'chart_analyst') THEN 'capability'
  ELSE 'workflow'
END
WHERE agent_kind_snapshot IS NULL OR TRIM(agent_kind_snapshot) = ''
"""
        )
    )


def _m105_indexes(conn: Connection) -> None:
    if _has_table(conn, "agent_configs"):
        _create_index_if_missing(
            conn,
            "ix_agent_configs_kind_visible",
            "CREATE INDEX ix_agent_configs_kind_visible ON agent_configs(kind, visible)",
        )
        _create_index_if_missing(
            conn,
            "ix_agent_configs_order",
            "CREATE INDEX ix_agent_configs_order ON agent_configs(display_order, name)",
        )
    if _has_table(conn, "agent_runs"):
        _create_index_if_missing(
            conn,
            "ix_agent_runs_agent_created",
            "CREATE INDEX ix_agent_runs_agent_created ON agent_runs(agent_name, created_at)",
        )
    if _has_table(conn, "analysis_history"):
        _create_index_if_missing(
            conn,
            "ix_analysis_history_kind_date",
            "CREATE INDEX ix_analysis_history_kind_date ON analysis_history(agent_kind_snapshot, analysis_date)",
        )
        _create_index_if_missing(
            conn,
            "ix_analysis_history_agent_updated",
            "CREATE INDEX ix_analysis_history_agent_updated ON analysis_history(agent_name, updated_at)",
        )


def _m106_log_observability(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "log_entries",
        "trace_id",
        "ALTER TABLE log_entries ADD COLUMN trace_id TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "run_id",
        "ALTER TABLE log_entries ADD COLUMN run_id TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "agent_name",
        "ALTER TABLE log_entries ADD COLUMN agent_name TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "event",
        "ALTER TABLE log_entries ADD COLUMN event TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "tags",
        "ALTER TABLE log_entries ADD COLUMN tags TEXT DEFAULT '{}'",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "notify_status",
        "ALTER TABLE log_entries ADD COLUMN notify_status TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "log_entries",
        "notify_reason",
        "ALTER TABLE log_entries ADD COLUMN notify_reason TEXT DEFAULT ''",
    )

    if _has_table(conn, "log_entries"):
        _create_index_if_missing(
            conn,
            "ix_log_entries_time_id",
            "CREATE INDEX ix_log_entries_time_id ON log_entries(timestamp, id)",
        )
        _create_index_if_missing(
            conn,
            "ix_log_entries_trace",
            "CREATE INDEX ix_log_entries_trace ON log_entries(trace_id)",
        )
        _create_index_if_missing(
            conn,
            "ix_log_entries_agent_event",
            "CREATE INDEX ix_log_entries_agent_event ON log_entries(agent_name, event)",
        )


def _m107_suggestion_market_dimension(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "stock_suggestions",
        "stock_market",
        "ALTER TABLE stock_suggestions ADD COLUMN stock_market TEXT DEFAULT 'CN'",
    )

    if not _has_table(conn, "stock_suggestions"):
        return

    # 历史数据平滑回填：优先从 stocks 里推断 market，否则回退 CN。
    conn.execute(
        text(
            """
UPDATE stock_suggestions
SET stock_market = COALESCE(
    (
      SELECT s.market
      FROM stocks s
      WHERE s.symbol = stock_suggestions.stock_symbol
      ORDER BY CASE WHEN s.market='CN' THEN 0 ELSE 1 END, s.id ASC
      LIMIT 1
    ),
    'CN'
)
WHERE stock_market IS NULL OR TRIM(stock_market) = ''
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_suggestion_market_symbol_time",
        "CREATE INDEX ix_suggestion_market_symbol_time ON stock_suggestions(stock_market, stock_symbol, created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_suggestion_market_expires",
        "CREATE INDEX ix_suggestion_market_expires ON stock_suggestions(stock_market, expires_at)",
    )


def _m108_entry_candidates_table(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS entry_candidates (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  stock_name TEXT DEFAULT '',
  snapshot_date TEXT NOT NULL,
  status TEXT DEFAULT 'active',
  score REAL NOT NULL DEFAULT 0,
  confidence REAL,
  action TEXT NOT NULL DEFAULT 'watch',
  action_label TEXT NOT NULL DEFAULT '观望',
  signal TEXT DEFAULT '',
  reason TEXT DEFAULT '',
  entry_low REAL,
  entry_high REAL,
  stop_loss REAL,
  target_price REAL,
  invalidation TEXT DEFAULT '',
  source_agent TEXT DEFAULT '',
  source_suggestion_id INTEGER,
  source_trace_id TEXT DEFAULT '',
  evidence TEXT DEFAULT '[]',
  plan TEXT DEFAULT '{}',
  meta TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_entry_candidate_stock_date UNIQUE(stock_symbol, stock_market, snapshot_date)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_entry_candidate_score_date",
        "CREATE INDEX ix_entry_candidate_score_date ON entry_candidates(snapshot_date, score)",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_candidate_status_updated",
        "CREATE INDEX ix_entry_candidate_status_updated ON entry_candidates(status, updated_at)",
    )

    # 历史平滑迁移：将每个市场/股票最新建议回填为“今日候选”基线记录。
    today = date.today().strftime("%Y-%m-%d")
    conn.execute(
        text(
            """
INSERT OR IGNORE INTO entry_candidates (
  stock_symbol, stock_market, stock_name, snapshot_date,
  status, score, action, action_label, signal, reason,
  source_agent, source_suggestion_id, evidence, plan, meta
)
SELECT
  s.stock_symbol,
  COALESCE(NULLIF(TRIM(s.stock_market), ''), 'CN') AS stock_market,
  COALESCE(s.stock_name, ''),
  :today AS snapshot_date,
  CASE
    WHEN s.action IN ('buy', 'add', 'hold', 'watch') THEN 'active'
    ELSE 'inactive'
  END AS status,
  CASE
    WHEN s.action = 'buy' THEN 78
    WHEN s.action = 'add' THEN 72
    WHEN s.action = 'hold' THEN 58
    WHEN s.action = 'watch' THEN 50
    ELSE 30
  END AS score,
  COALESCE(s.action, 'watch'),
  COALESCE(s.action_label, '观望'),
  COALESCE(s.signal, ''),
  COALESCE(s.reason, ''),
  COALESCE(s.agent_name, ''),
  s.id,
  '[]',
  '{}',
  COALESCE(s.meta, '{}')
FROM stock_suggestions s
JOIN (
  SELECT stock_symbol, COALESCE(NULLIF(TRIM(stock_market), ''), 'CN') AS stock_market, MAX(id) AS max_id
  FROM stock_suggestions
  GROUP BY stock_symbol, COALESCE(NULLIF(TRIM(stock_market), ''), 'CN')
) latest
ON latest.max_id = s.id
"""
        ),
        {"today": today},
    )


def _m109_entry_candidate_upgrade(conn: Connection) -> None:
    _add_column_if_missing(
        conn,
        "entry_candidates",
        "candidate_source",
        "ALTER TABLE entry_candidates ADD COLUMN candidate_source TEXT DEFAULT 'watchlist'",
    )
    _add_column_if_missing(
        conn,
        "entry_candidates",
        "strategy_tags",
        "ALTER TABLE entry_candidates ADD COLUMN strategy_tags TEXT DEFAULT '[]'",
    )
    _add_column_if_missing(
        conn,
        "entry_candidates",
        "is_holding_snapshot",
        "ALTER TABLE entry_candidates ADD COLUMN is_holding_snapshot INTEGER DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "entry_candidates",
        "plan_quality",
        "ALTER TABLE entry_candidates ADD COLUMN plan_quality INTEGER DEFAULT 0",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_candidate_source_score",
        "CREATE INDEX ix_entry_candidate_source_score ON entry_candidates(candidate_source, score)",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_candidate_market_status",
        "CREATE INDEX ix_entry_candidate_market_status ON entry_candidates(stock_market, status)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS entry_candidate_feedback (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snapshot_date TEXT DEFAULT '',
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  candidate_source TEXT NOT NULL DEFAULT 'watchlist',
  strategy_tags TEXT DEFAULT '[]',
  useful INTEGER DEFAULT 1,
  reason TEXT DEFAULT '',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_entry_feedback_time",
        "CREATE INDEX ix_entry_feedback_time ON entry_candidate_feedback(created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_feedback_symbol_day",
        "CREATE INDEX ix_entry_feedback_symbol_day ON entry_candidate_feedback(stock_market, stock_symbol, snapshot_date)",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_feedback_source",
        "CREATE INDEX ix_entry_feedback_source ON entry_candidate_feedback(candidate_source)",
    )


def _m110_entry_candidate_outcomes(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS entry_candidate_outcomes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  candidate_id INTEGER NOT NULL REFERENCES entry_candidates(id) ON DELETE CASCADE,
  snapshot_date TEXT DEFAULT '',
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  candidate_source TEXT NOT NULL DEFAULT 'watchlist',
  strategy_tags TEXT DEFAULT '[]',
  horizon_days INTEGER NOT NULL DEFAULT 1,
  target_date TEXT DEFAULT '',
  base_price REAL,
  outcome_price REAL,
  outcome_return_pct REAL,
  hit_target INTEGER,
  hit_stop INTEGER,
  outcome_status TEXT DEFAULT 'pending',
  meta TEXT DEFAULT '{}',
  evaluated_at DATETIME,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_entry_outcome_candidate_horizon UNIQUE(candidate_id, horizon_days)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_entry_outcome_status_horizon",
        "CREATE INDEX ix_entry_outcome_status_horizon ON entry_candidate_outcomes(outcome_status, horizon_days)",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_outcome_symbol_day",
        "CREATE INDEX ix_entry_outcome_symbol_day ON entry_candidate_outcomes(stock_market, stock_symbol, snapshot_date)",
    )


def _m111_strategy_layer(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_catalog (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  code TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  description TEXT DEFAULT '',
  version TEXT DEFAULT 'v1',
  enabled INTEGER DEFAULT 1,
  market_scope TEXT DEFAULT 'ALL',
  risk_level TEXT DEFAULT 'medium',
  params TEXT DEFAULT '{}',
  default_weight REAL DEFAULT 1.0,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_catalog_enabled",
        "CREATE INDEX ix_strategy_catalog_enabled ON strategy_catalog(enabled)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_signal_runs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snapshot_date TEXT NOT NULL,
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  stock_name TEXT DEFAULT '',
  strategy_code TEXT NOT NULL,
  strategy_name TEXT DEFAULT '',
  strategy_version TEXT DEFAULT 'v1',
  risk_level TEXT DEFAULT 'medium',
  source_pool TEXT DEFAULT 'watchlist',
  score REAL NOT NULL DEFAULT 0,
  rank_score REAL NOT NULL DEFAULT 0,
  confidence REAL,
  status TEXT DEFAULT 'active',
  action TEXT DEFAULT 'watch',
  action_label TEXT DEFAULT '观望',
  signal TEXT DEFAULT '',
  reason TEXT DEFAULT '',
  evidence TEXT DEFAULT '[]',
  holding_days INTEGER DEFAULT 3,
  entry_low REAL,
  entry_high REAL,
  stop_loss REAL,
  target_price REAL,
  invalidation TEXT DEFAULT '',
  plan_quality INTEGER DEFAULT 0,
  source_agent TEXT DEFAULT '',
  source_suggestion_id INTEGER,
  source_candidate_id INTEGER,
  trace_id TEXT DEFAULT '',
  is_holding_snapshot INTEGER DEFAULT 0,
  context_quality_score REAL,
  payload TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_strategy_signal_daily_unique UNIQUE(snapshot_date, stock_symbol, stock_market, strategy_code, source_candidate_id)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_signal_snapshot_rank",
        "CREATE INDEX ix_strategy_signal_snapshot_rank ON strategy_signal_runs(snapshot_date, rank_score)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_signal_strategy_market",
        "CREATE INDEX ix_strategy_signal_strategy_market ON strategy_signal_runs(strategy_code, stock_market)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_signal_status",
        "CREATE INDEX ix_strategy_signal_status ON strategy_signal_runs(status, updated_at)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_outcomes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_run_id INTEGER NOT NULL REFERENCES strategy_signal_runs(id) ON DELETE CASCADE,
  strategy_code TEXT NOT NULL,
  snapshot_date TEXT DEFAULT '',
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  source_pool TEXT DEFAULT 'watchlist',
  horizon_days INTEGER NOT NULL DEFAULT 1,
  target_date TEXT DEFAULT '',
  base_price REAL,
  outcome_price REAL,
  outcome_return_pct REAL,
  hit_target INTEGER,
  hit_stop INTEGER,
  outcome_status TEXT DEFAULT 'pending',
  meta TEXT DEFAULT '{}',
  evaluated_at DATETIME,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_strategy_outcome_signal_horizon UNIQUE(signal_run_id, horizon_days)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_outcome_strategy_horizon",
        "CREATE INDEX ix_strategy_outcome_strategy_horizon ON strategy_outcomes(strategy_code, horizon_days)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_outcome_market_date",
        "CREATE INDEX ix_strategy_outcome_market_date ON strategy_outcomes(stock_market, target_date)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_outcome_status",
        "CREATE INDEX ix_strategy_outcome_status ON strategy_outcomes(outcome_status, evaluated_at)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_weights (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  strategy_code TEXT NOT NULL,
  market TEXT NOT NULL DEFAULT 'ALL',
  regime TEXT NOT NULL DEFAULT 'default',
  weight REAL NOT NULL DEFAULT 1.0,
  reason TEXT DEFAULT '',
  meta TEXT DEFAULT '{}',
  effective_from DATETIME DEFAULT CURRENT_TIMESTAMP,
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_strategy_weight_key UNIQUE(strategy_code, market, regime)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_weight_effective",
        "CREATE INDEX ix_strategy_weight_effective ON strategy_weights(effective_from)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_weight_history (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  strategy_code TEXT NOT NULL,
  market TEXT NOT NULL DEFAULT 'ALL',
  regime TEXT NOT NULL DEFAULT 'default',
  old_weight REAL NOT NULL DEFAULT 1.0,
  new_weight REAL NOT NULL DEFAULT 1.0,
  reason TEXT DEFAULT '',
  window_days INTEGER DEFAULT 45,
  sample_size INTEGER DEFAULT 0,
  meta TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_weight_history_time",
        "CREATE INDEX ix_strategy_weight_history_time ON strategy_weight_history(created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_weight_history_strategy_market",
        "CREATE INDEX ix_strategy_weight_history_strategy_market ON strategy_weight_history(strategy_code, market)",
    )

    # Seed strategy catalog (parameterized to avoid ':' bind parsing in JSON literals)
    seed_sql = text(
        """
INSERT OR IGNORE INTO strategy_catalog(
  code, name, description, version, enabled, market_scope, risk_level, params, default_weight
)
VALUES(
  :code, :name, :description, :version, :enabled, :market_scope, :risk_level, :params, :default_weight
)
"""
    )
    seed_rows = [
        {
            "code": "trend_follow",
            "name": "趋势延续",
            "description": "顺势跟随，优先均线多头且动量延续",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "medium",
            "params": '{"horizon_days":5}',
            "default_weight": 1.15,
        },
        {
            "code": "macd_golden",
            "name": "MACD金叉",
            "description": "MACD 金叉确认，偏中短线",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "medium",
            "params": '{"horizon_days":3}',
            "default_weight": 1.10,
        },
        {
            "code": "volume_breakout",
            "name": "放量突破",
            "description": "放量突破关键位，偏进攻",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "high",
            "params": '{"horizon_days":3}',
            "default_weight": 1.18,
        },
        {
            "code": "pullback",
            "name": "回踩确认",
            "description": "回踩支撑后二次启动",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "low",
            "params": '{"horizon_days":5}',
            "default_weight": 1.05,
        },
        {
            "code": "rebound",
            "name": "超跌反弹",
            "description": "超跌后的反弹交易",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "high",
            "params": '{"horizon_days":3}',
            "default_weight": 0.95,
        },
        {
            "code": "watchlist_agent",
            "name": "Agent建议",
            "description": "来自既有 Agent 的综合建议映射",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "medium",
            "params": '{"horizon_days":3}',
            "default_weight": 1.00,
        },
        {
            "code": "market_scan",
            "name": "市场扫描",
            "description": "市场池扫描策略（热门与活跃）",
            "version": "v1",
            "enabled": 1,
            "market_scope": "ALL",
            "risk_level": "medium",
            "params": '{"horizon_days":3}',
            "default_weight": 1.08,
        },
    ]
    for row in seed_rows:
        conn.execute(seed_sql, row)

    # Legacy smooth migration: entry_candidates -> strategy_signal_runs
    if _has_table(conn, "entry_candidates"):
        conn.execute(
            text(
                """
INSERT OR IGNORE INTO strategy_signal_runs (
  snapshot_date, stock_symbol, stock_market, stock_name,
  strategy_code, strategy_name, strategy_version, risk_level, source_pool,
  score, rank_score, confidence, status, action, action_label, signal, reason,
  evidence, holding_days, entry_low, entry_high, stop_loss, target_price, invalidation,
  plan_quality, source_agent, source_suggestion_id, source_candidate_id, trace_id,
  is_holding_snapshot, payload, created_at, updated_at
)
SELECT
  ec.snapshot_date,
  ec.stock_symbol,
  ec.stock_market,
  ec.stock_name,
  CASE
    WHEN ec.strategy_tags LIKE '%trend_follow%' THEN 'trend_follow'
    WHEN ec.strategy_tags LIKE '%macd_golden%' THEN 'macd_golden'
    WHEN ec.strategy_tags LIKE '%volume_breakout%' THEN 'volume_breakout'
    WHEN ec.strategy_tags LIKE '%pullback%' THEN 'pullback'
    WHEN ec.strategy_tags LIKE '%rebound%' THEN 'rebound'
    WHEN ec.candidate_source = 'market_scan' THEN 'market_scan'
    ELSE 'watchlist_agent'
  END AS strategy_code,
  CASE
    WHEN ec.strategy_tags LIKE '%trend_follow%' THEN '趋势延续'
    WHEN ec.strategy_tags LIKE '%macd_golden%' THEN 'MACD金叉'
    WHEN ec.strategy_tags LIKE '%volume_breakout%' THEN '放量突破'
    WHEN ec.strategy_tags LIKE '%pullback%' THEN '回踩确认'
    WHEN ec.strategy_tags LIKE '%rebound%' THEN '超跌反弹'
    WHEN ec.candidate_source = 'market_scan' THEN '市场扫描'
    ELSE 'Agent建议'
  END AS strategy_name,
  'v1' AS strategy_version,
  CASE
    WHEN ec.action IN ('buy', 'add') AND ec.score >= 80 THEN 'high'
    WHEN ec.action IN ('watch', 'hold') THEN 'low'
    ELSE 'medium'
  END AS risk_level,
  COALESCE(ec.candidate_source, 'watchlist') AS source_pool,
  ec.score,
  ec.score,
  ec.confidence,
  ec.status,
  ec.action,
  ec.action_label,
  COALESCE(ec.signal, ''),
  COALESCE(ec.reason, ''),
  COALESCE(ec.evidence, '[]'),
  3,
  ec.entry_low,
  ec.entry_high,
  ec.stop_loss,
  ec.target_price,
  COALESCE(ec.invalidation, ''),
  COALESCE(ec.plan_quality, 0),
  COALESCE(ec.source_agent, ''),
  ec.source_suggestion_id,
  ec.id,
  COALESCE(ec.source_trace_id, ''),
  COALESCE(ec.is_holding_snapshot, 0),
  COALESCE(ec.meta, '{}'),
  ec.created_at,
  ec.updated_at
FROM entry_candidates ec
"""
            )
        )

    # Legacy smooth migration: entry_candidate_outcomes -> strategy_outcomes
    if _has_table(conn, "entry_candidate_outcomes"):
        conn.execute(
            text(
                """
INSERT OR IGNORE INTO strategy_outcomes (
  signal_run_id, strategy_code, snapshot_date, stock_symbol, stock_market, source_pool,
  horizon_days, target_date, base_price, outcome_price, outcome_return_pct,
  hit_target, hit_stop, outcome_status, meta, evaluated_at, created_at
)
SELECT
  sr.id,
  sr.strategy_code,
  eco.snapshot_date,
  eco.stock_symbol,
  eco.stock_market,
  COALESCE(eco.candidate_source, 'watchlist'),
  eco.horizon_days,
  eco.target_date,
  eco.base_price,
  eco.outcome_price,
  eco.outcome_return_pct,
  eco.hit_target,
  eco.hit_stop,
  eco.outcome_status,
  COALESCE(eco.meta, '{}'),
  eco.evaluated_at,
  eco.created_at
FROM entry_candidate_outcomes eco
JOIN strategy_signal_runs sr ON sr.source_candidate_id = eco.candidate_id
"""
            )
        )


def _m112_strategy_analytics_snapshots(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS market_regime_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snapshot_date TEXT NOT NULL,
  market TEXT NOT NULL DEFAULT 'CN',
  regime TEXT NOT NULL DEFAULT 'neutral',
  regime_score REAL NOT NULL DEFAULT 0.0,
  confidence REAL NOT NULL DEFAULT 0.0,
  breadth_up_pct REAL,
  avg_change_pct REAL,
  volatility_pct REAL,
  active_ratio REAL,
  sample_size INTEGER DEFAULT 0,
  meta TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_market_regime_day_market UNIQUE(snapshot_date, market)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_market_regime_snapshot",
        "CREATE INDEX ix_market_regime_snapshot ON market_regime_snapshots(snapshot_date, market)",
    )
    _create_index_if_missing(
        conn,
        "ix_market_regime_type",
        "CREATE INDEX ix_market_regime_type ON market_regime_snapshots(regime)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_factor_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  signal_run_id INTEGER NOT NULL REFERENCES strategy_signal_runs(id) ON DELETE CASCADE,
  snapshot_date TEXT NOT NULL,
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  strategy_code TEXT NOT NULL,
  alpha_score REAL DEFAULT 0.0,
  catalyst_score REAL DEFAULT 0.0,
  quality_score REAL DEFAULT 0.0,
  risk_penalty REAL DEFAULT 0.0,
  crowd_penalty REAL DEFAULT 0.0,
  source_bonus REAL DEFAULT 0.0,
  regime_multiplier REAL DEFAULT 1.0,
  final_score REAL NOT NULL DEFAULT 0.0,
  factor_payload TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_strategy_factor_signal UNIQUE(signal_run_id)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_factor_snapshot_score",
        "CREATE INDEX ix_strategy_factor_snapshot_score ON strategy_factor_snapshots(snapshot_date, final_score)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_factor_strategy_market",
        "CREATE INDEX ix_strategy_factor_strategy_market ON strategy_factor_snapshots(strategy_code, stock_market)",
    )

    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS portfolio_risk_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snapshot_date TEXT NOT NULL,
  market TEXT NOT NULL DEFAULT 'CN',
  total_signals INTEGER DEFAULT 0,
  active_signals INTEGER DEFAULT 0,
  held_signals INTEGER DEFAULT 0,
  unheld_signals INTEGER DEFAULT 0,
  high_risk_ratio REAL,
  concentration_top5 REAL,
  avg_rank_score REAL,
  risk_level TEXT DEFAULT 'medium',
  meta TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_portfolio_risk_day_market UNIQUE(snapshot_date, market)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_portfolio_risk_snapshot",
        "CREATE INDEX ix_portfolio_risk_snapshot ON portfolio_risk_snapshots(snapshot_date, market)",
    )

    if not _has_table(conn, "strategy_signal_runs"):
        return

    rows = conn.execute(
        text(
            """
SELECT
  id,
  snapshot_date,
  stock_symbol,
  stock_market,
  strategy_code,
  status,
  risk_level,
  rank_score,
  is_holding_snapshot,
  payload
FROM strategy_signal_runs
ORDER BY snapshot_date DESC, stock_market ASC, rank_score DESC
"""
        )
    ).fetchall()
    if not rows:
        return

    factor_insert = text(
        """
INSERT OR IGNORE INTO strategy_factor_snapshots(
  signal_run_id, snapshot_date, stock_symbol, stock_market, strategy_code,
  alpha_score, catalyst_score, quality_score, risk_penalty, crowd_penalty, source_bonus,
  regime_multiplier, final_score, factor_payload
)
VALUES(
  :signal_run_id, :snapshot_date, :stock_symbol, :stock_market, :strategy_code,
  :alpha_score, :catalyst_score, :quality_score, :risk_penalty, :crowd_penalty, :source_bonus,
  :regime_multiplier, :final_score, :factor_payload
)
"""
    )

    bucket: dict[tuple[str, str], dict] = {}
    for r in rows:
        signal_id = int(r[0])
        snapshot_date = str(r[1] or "")
        stock_symbol = str(r[2] or "")
        stock_market = str(r[3] or "CN")
        strategy_code = str(r[4] or "")
        status = str(r[5] or "")
        risk_level = str(r[6] or "medium")
        rank_score = float(r[7] or 0.0)
        is_holding = bool(r[8] or 0)
        payload_raw = r[9]

        payload_obj = {}
        if isinstance(payload_raw, str) and payload_raw.strip():
            try:
                payload_obj = json.loads(payload_raw)
            except Exception:
                payload_obj = {}
        elif isinstance(payload_raw, dict):
            payload_obj = payload_raw

        change_pct = None
        source_meta = payload_obj.get("source_meta") if isinstance(payload_obj, dict) else None
        if isinstance(source_meta, dict):
            quote = source_meta.get("quote") if isinstance(source_meta.get("quote"), dict) else {}
            try:
                if quote.get("change_pct") is not None:
                    change_pct = float(quote.get("change_pct"))
            except Exception:
                change_pct = None

        # Backfill factor snapshot with conservative decomposition.
        conn.execute(
            factor_insert,
            {
                "signal_run_id": signal_id,
                "snapshot_date": snapshot_date,
                "stock_symbol": stock_symbol,
                "stock_market": stock_market,
                "strategy_code": strategy_code,
                "alpha_score": round(rank_score * 0.35, 4),
                "catalyst_score": 0.0,
                "quality_score": round(rank_score * 0.15, 4),
                "risk_penalty": 0.0,
                "crowd_penalty": 0.0,
                "source_bonus": 0.0,
                "regime_multiplier": 1.0,
                "final_score": round(rank_score, 4),
                "factor_payload": json.dumps(
                    {
                        "backfilled": True,
                        "change_pct": change_pct,
                    },
                    ensure_ascii=False,
                ),
            },
        )

        key = (snapshot_date, stock_market)
        agg = bucket.setdefault(
            key,
            {
                "scores": [],
                "changes": [],
                "total": 0,
                "active": 0,
                "held": 0,
                "high_risk": 0,
            },
        )
        agg["total"] += 1
        if status == "active":
            agg["active"] += 1
        if is_holding:
            agg["held"] += 1
        if risk_level == "high":
            agg["high_risk"] += 1
        agg["scores"].append(rank_score)
        if change_pct is not None:
            agg["changes"].append(change_pct)

    regime_insert = text(
        """
INSERT OR REPLACE INTO market_regime_snapshots(
  snapshot_date, market, regime, regime_score, confidence, breadth_up_pct,
  avg_change_pct, volatility_pct, active_ratio, sample_size, meta, updated_at
)
VALUES(
  :snapshot_date, :market, :regime, :regime_score, :confidence, :breadth_up_pct,
  :avg_change_pct, :volatility_pct, :active_ratio, :sample_size, :meta, CURRENT_TIMESTAMP
)
"""
    )
    risk_insert = text(
        """
INSERT OR REPLACE INTO portfolio_risk_snapshots(
  snapshot_date, market, total_signals, active_signals, held_signals, unheld_signals,
  high_risk_ratio, concentration_top5, avg_rank_score, risk_level, meta, updated_at
)
VALUES(
  :snapshot_date, :market, :total_signals, :active_signals, :held_signals, :unheld_signals,
  :high_risk_ratio, :concentration_top5, :avg_rank_score, :risk_level, :meta, CURRENT_TIMESTAMP
)
"""
    )

    for (snap, market), agg in bucket.items():
        total = int(agg["total"] or 0)
        active = int(agg["active"] or 0)
        held = int(agg["held"] or 0)
        unheld = max(0, total - held)
        scores = sorted([float(x) for x in agg["scores"] if x is not None], reverse=True)
        score_sum = sum(scores)
        avg_score = (score_sum / total) if total else 0.0
        top5 = sum(scores[:5])
        concentration = (top5 / score_sum) if score_sum > 0 else 0.0
        high_risk_ratio = (float(agg["high_risk"]) / total) if total else 0.0

        changes = [float(x) for x in agg["changes"] if x is not None]
        breadth_up_pct = (
            sum(1 for c in changes if c > 0) / len(changes) * 100.0 if changes else None
        )
        avg_change_pct = (sum(changes) / len(changes)) if changes else None
        volatility_pct = None
        if len(changes) >= 2:
            mean = sum(changes) / len(changes)
            variance = sum((c - mean) ** 2 for c in changes) / (len(changes) - 1)
            volatility_pct = variance ** 0.5

        active_ratio = (active / total) if total else 0.0
        breadth_norm = (
            max(-1.0, min(1.0, ((breadth_up_pct or 50.0) - 50.0) / 50.0))
            if breadth_up_pct is not None
            else 0.0
        )
        change_norm = (
            max(-1.0, min(1.0, (avg_change_pct or 0.0) / 3.0))
            if avg_change_pct is not None
            else 0.0
        )
        active_norm = max(-1.0, min(1.0, (active_ratio - 0.5) / 0.5))
        regime_score = 0.45 * breadth_norm + 0.30 * change_norm + 0.25 * active_norm
        if regime_score >= 0.20:
            regime = "bullish"
        elif regime_score <= -0.20:
            regime = "bearish"
        else:
            regime = "neutral"
        confidence = min(
            1.0,
            max(0.0, abs(regime_score) * 1.4 + min(0.4, total / 250.0)),
        )

        if high_risk_ratio >= 0.45 or concentration >= 0.65:
            risk_level = "high"
        elif high_risk_ratio >= 0.28 or concentration >= 0.48:
            risk_level = "medium"
        else:
            risk_level = "low"

        conn.execute(
            regime_insert,
            {
                "snapshot_date": snap,
                "market": market,
                "regime": regime,
                "regime_score": round(regime_score, 4),
                "confidence": round(confidence, 4),
                "breadth_up_pct": round(breadth_up_pct, 4) if breadth_up_pct is not None else None,
                "avg_change_pct": round(avg_change_pct, 4) if avg_change_pct is not None else None,
                "volatility_pct": round(volatility_pct, 4) if volatility_pct is not None else None,
                "active_ratio": round(active_ratio, 4),
                "sample_size": total,
                "meta": json.dumps(
                    {
                        "from_strategy_runs": True,
                        "active_signals": active,
                    },
                    ensure_ascii=False,
                ),
            },
        )
        conn.execute(
            risk_insert,
            {
                "snapshot_date": snap,
                "market": market,
                "total_signals": total,
                "active_signals": active,
                "held_signals": held,
                "unheld_signals": unheld,
                "high_risk_ratio": round(high_risk_ratio, 4),
                "concentration_top5": round(concentration, 4),
                "avg_rank_score": round(avg_score, 4),
                "risk_level": risk_level,
                "meta": json.dumps(
                    {
                        "from_strategy_runs": True,
                        "score_sum": round(score_sum, 4),
                    },
                    ensure_ascii=False,
                ),
            },
        )


def _m113_market_scan_snapshot_and_mixed_source(conn: Connection) -> None:
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS market_scan_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snapshot_date TEXT NOT NULL,
  stock_symbol TEXT NOT NULL,
  stock_market TEXT NOT NULL DEFAULT 'CN',
  stock_name TEXT DEFAULT '',
  source TEXT NOT NULL DEFAULT 'market_scan',
  score_seed REAL NOT NULL DEFAULT 0.0,
  quote TEXT DEFAULT '{}',
  meta TEXT DEFAULT '{}',
  created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT uq_market_scan_snapshot_symbol UNIQUE(snapshot_date, stock_symbol, stock_market)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_market_scan_snapshot_day_market",
        "CREATE INDEX ix_market_scan_snapshot_day_market ON market_scan_snapshots(snapshot_date, stock_market)",
    )
    _create_index_if_missing(
        conn,
        "ix_market_scan_snapshot_source",
        "CREATE INDEX ix_market_scan_snapshot_source ON market_scan_snapshots(snapshot_date, source)",
    )

    if _has_table(conn, "entry_candidates"):
        conn.execute(
            text(
                """
UPDATE entry_candidates
SET candidate_source = 'mixed'
WHERE candidate_source = 'market_scan'
  AND source_suggestion_id IS NOT NULL
"""
            )
        )
    if _has_table(conn, "strategy_signal_runs"):
        conn.execute(
            text(
                """
UPDATE strategy_signal_runs
SET source_pool = 'mixed'
WHERE source_pool = 'market_scan'
  AND source_suggestion_id IS NOT NULL
"""
            )
        )


def _m114_paper_trading_tables(conn: Connection) -> None:
    """创建模拟盘三张表。"""
    if not _has_table(conn, "paper_trading_account"):
        conn.execute(
            text(
                """
CREATE TABLE paper_trading_account (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    initial_capital REAL NOT NULL DEFAULT 1000000.0,
    current_capital REAL NOT NULL DEFAULT 1000000.0,
    total_pnl REAL NOT NULL DEFAULT 0.0,
    total_trades INTEGER NOT NULL DEFAULT 0,
    winning_trades INTEGER NOT NULL DEFAULT 0,
    max_drawdown_pct REAL NOT NULL DEFAULT 0.0,
    peak_capital REAL NOT NULL DEFAULT 1000000.0,
    enabled BOOLEAN DEFAULT 1,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
            )
        )
    if not _has_table(conn, "paper_trading_positions"):
        conn.execute(
            text(
                """
CREATE TABLE paper_trading_positions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_symbol TEXT NOT NULL,
    stock_market TEXT NOT NULL DEFAULT 'CN',
    stock_name TEXT DEFAULT '',
    quantity INTEGER NOT NULL DEFAULT 100,
    entry_price REAL NOT NULL,
    stop_loss REAL,
    target_price REAL,
    current_price REAL,
    unrealized_pnl REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL DEFAULT 'open',
    signal_run_id INTEGER,
    signal_snapshot_date TEXT DEFAULT '',
    signal_action TEXT DEFAULT '',
    strategy_code TEXT DEFAULT '',
    opened_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    closed_at DATETIME,
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
            )
        )
        conn.execute(text("CREATE INDEX ix_paper_pos_status ON paper_trading_positions(status)"))
        conn.execute(text("CREATE INDEX ix_paper_pos_symbol_market ON paper_trading_positions(stock_symbol, stock_market)"))
    if not _has_table(conn, "paper_trading_trades"):
        conn.execute(
            text(
                """
CREATE TABLE paper_trading_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    stock_symbol TEXT NOT NULL,
    stock_market TEXT NOT NULL DEFAULT 'CN',
    stock_name TEXT DEFAULT '',
    quantity INTEGER NOT NULL DEFAULT 100,
    entry_price REAL NOT NULL,
    exit_price REAL NOT NULL,
    pnl REAL NOT NULL DEFAULT 0.0,
    pnl_pct REAL NOT NULL DEFAULT 0.0,
    exit_reason TEXT NOT NULL DEFAULT '',
    signal_run_id INTEGER,
    signal_snapshot_date TEXT DEFAULT '',
    strategy_code TEXT DEFAULT '',
    holding_days INTEGER DEFAULT 0,
    opened_at DATETIME,
    closed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    meta TEXT DEFAULT '{}'
)
"""
            )
        )
        conn.execute(text("CREATE INDEX ix_paper_trade_closed ON paper_trading_trades(closed_at)"))
        conn.execute(text("CREATE INDEX ix_paper_trade_symbol ON paper_trading_trades(stock_symbol, stock_market)"))


def _m115_paper_trading_excluded_markets(conn: Connection) -> None:
    """模拟盘账户新增 excluded_markets 字段。"""
    _add_column_if_missing(
        conn,
        "paper_trading_account",
        "excluded_markets",
        "ALTER TABLE paper_trading_account ADD COLUMN excluded_markets TEXT DEFAULT '[]'",
    )


def _m116_chat_tables(conn: Connection) -> None:
    """AI 对话表。"""
    conn.execute(
        text("""
        CREATE TABLE IF NOT EXISTS chat_conversations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            title TEXT DEFAULT '',
            stock_symbol TEXT,
            stock_market TEXT,
            ai_model_id INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)
    )
    conn.execute(
        text("""
        CREATE TABLE IF NOT EXISTS chat_messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            conversation_id INTEGER NOT NULL,
            role TEXT NOT NULL DEFAULT 'user',
            content TEXT NOT NULL DEFAULT '',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)
    )
    _create_index_if_missing(
        conn, "ix_chat_conv_updated",
        "CREATE INDEX ix_chat_conv_updated ON chat_conversations(updated_at)",
    )
    _create_index_if_missing(
        conn, "ix_chat_conv_stock",
        "CREATE INDEX ix_chat_conv_stock ON chat_conversations(stock_symbol, stock_market)",
    )
    _create_index_if_missing(
        conn, "ix_chat_msg_conv",
        "CREATE INDEX ix_chat_msg_conv ON chat_messages(conversation_id, created_at)",
    )


def _m117_chat_initial_context(conn: Connection) -> None:
    """Add initial_context column to chat_conversations."""
    try:
        conn.execute(text("ALTER TABLE chat_conversations ADD COLUMN initial_context TEXT"))
    except Exception:
        pass  # column already exists


def _m118_paper_trading_market_allocations(conn: Connection) -> None:
    """模拟盘账户新增 market_allocations（各市场投资比例），并由 excluded_markets 回填。"""
    _add_column_if_missing(
        conn,
        "paper_trading_account",
        "market_allocations",
        "ALTER TABLE paper_trading_account ADD COLUMN market_allocations TEXT DEFAULT '{}'",
    )
    if not _has_table(conn, "paper_trading_account"):
        return

    # 迁移必须自包含，不能依赖业务模块的运行时代码。
    def allocations_from_excluded(excluded: list[str]) -> dict[str, float]:
        markets = ("CN", "HK", "US")
        defaults = {"CN": 0.5, "HK": 0.3, "US": 0.2}
        excluded_set = {market.upper() for market in excluded}
        weights = {market: defaults[market] for market in markets if market not in excluded_set}
        total = sum(weights.values())
        if total <= 0:
            return {"CN": 1.0, "HK": 0.0, "US": 0.0}
        return {market: round(weights.get(market, 0.0) / total, 6) for market in markets}

    rows = conn.execute(
        text("SELECT id, excluded_markets, market_allocations FROM paper_trading_account")
    ).fetchall()
    for r in rows:
        row_id = r[0]

        # 已有非空比例则跳过，避免覆盖用户配置
        raw_alloc = r[2]
        has_alloc = False
        if isinstance(raw_alloc, str) and raw_alloc.strip() and raw_alloc.strip() not in ("{}", "null"):
            try:
                has_alloc = bool(json.loads(raw_alloc))
            except Exception:
                has_alloc = False
        elif isinstance(raw_alloc, dict):
            has_alloc = bool(raw_alloc)
        if has_alloc:
            continue

        excluded: list[str] = []
        raw_excluded = r[1]
        if isinstance(raw_excluded, str) and raw_excluded.strip():
            try:
                parsed = json.loads(raw_excluded)
                if isinstance(parsed, list):
                    excluded = [str(x) for x in parsed]
            except Exception:
                excluded = []
        elif isinstance(raw_excluded, list):
            excluded = [str(x) for x in raw_excluded]

        alloc = allocations_from_excluded(excluded)
        conn.execute(
            text("UPDATE paper_trading_account SET market_allocations = :alloc WHERE id = :id"),
            {"alloc": json.dumps(alloc, ensure_ascii=False), "id": row_id},
        )


def _m119_pat_and_mcp_tables(conn: Connection) -> None:
    """PAT 令牌表 + MCP 调用日志表(MCP Server 鉴权与审计)。"""
    conn.execute(
        text(
            """
        CREATE TABLE IF NOT EXISTS personal_access_tokens (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT DEFAULT '',
            token_hash TEXT NOT NULL,
            prefix TEXT DEFAULT '',
            scopes_json TEXT DEFAULT '[]',
            expires_at TIMESTAMP,
            last_used_at TIMESTAMP,
            last_used_ip TEXT,
            revoked_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
        )
    )
    # 与 ORM 模型的自动唯一索引同名(token_hash unique+index),便于 create_all 复核
    _create_index_if_missing(
        conn,
        "ix_personal_access_tokens_token_hash",
        "CREATE UNIQUE INDEX ix_personal_access_tokens_token_hash "
        "ON personal_access_tokens(token_hash)",
    )
    _create_index_if_missing(
        conn,
        "ix_pat_revoked",
        "CREATE INDEX ix_pat_revoked ON personal_access_tokens(revoked_at)",
    )
    conn.execute(
        text(
            """
        CREATE TABLE IF NOT EXISTS mcp_call_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pat_id INTEGER,
            pat_prefix TEXT,
            tool_name TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'ok',
            error_message TEXT,
            args_summary TEXT,
            duration_ms INTEGER DEFAULT 0,
            client_ip TEXT,
            called_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """
        )
    )
    _create_index_if_missing(
        conn,
        "ix_mcp_log_tool",
        "CREATE INDEX ix_mcp_log_tool ON mcp_call_logs(tool_name)",
    )
    _create_index_if_missing(
        conn,
        "ix_mcp_log_called",
        "CREATE INDEX ix_mcp_log_called ON mcp_call_logs(called_at)",
    )


def _m120_agent_prediction_evaluation(conn: Connection) -> None:
    """建议后验分组与交易日口径。

    已存在记录保留旧自然日口径，避免升级时把历史结果悄悄改写；新记录由 ORM
    默认写入 trading_days。
    """
    _add_column_if_missing(
        conn,
        "agent_prediction_outcomes",
        "prediction_group_id",
        "ALTER TABLE agent_prediction_outcomes ADD COLUMN prediction_group_id TEXT",
    )
    _add_column_if_missing(
        conn,
        "agent_prediction_outcomes",
        "horizon_unit",
        "ALTER TABLE agent_prediction_outcomes "
        "ADD COLUMN horizon_unit TEXT NOT NULL DEFAULT 'calendar_days_legacy'",
    )
    _create_index_if_missing(
        conn,
        "ix_prediction_group_horizon",
        "CREATE INDEX ix_prediction_group_horizon "
        "ON agent_prediction_outcomes(prediction_group_id, horizon_days)",
    )


def _m121_backtest_runs(conn: Connection) -> None:
    """可持久化的策略回测运行记录。"""
    conn.execute(
        text(
            """
            CREATE TABLE IF NOT EXISTS backtest_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                status TEXT NOT NULL DEFAULT 'queued',
                strategy_code TEXT NOT NULL,
                strategy_version TEXT DEFAULT '',
                market TEXT NOT NULL DEFAULT 'CN',
                start_date TEXT NOT NULL,
                end_date TEXT NOT NULL,
                config JSON DEFAULT '{}',
                input_snapshot JSON DEFAULT '{}',
                result JSON DEFAULT '{}',
                error_message TEXT DEFAULT '',
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                started_at DATETIME,
                finished_at DATETIME
            )
            """
        )
    )
    _create_index_if_missing(
        conn,
        "ix_backtest_runs_created",
        "CREATE INDEX ix_backtest_runs_created ON backtest_runs(created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_backtest_runs_status_created",
        "CREATE INDEX ix_backtest_runs_status_created ON backtest_runs(status, created_at)",
    )


def _m122_assistant_task_snapshots(conn: Connection) -> None:
    """Durable assistant task, tool and artifact snapshots."""
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_task_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            conversation_id INTEGER NOT NULL,
            user_message_id INTEGER,
            final_message_id INTEGER,
            status TEXT NOT NULL DEFAULT 'pending',
            context JSON DEFAULT '{}',
            error_code TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            started_at DATETIME,
            finished_at DATETIME
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_task_steps (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_run_id INTEGER NOT NULL,
            step_index INTEGER NOT NULL,
            title TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'pending',
            detail JSON DEFAULT '{}',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_tool_invocations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_run_id INTEGER NOT NULL,
            call_id TEXT NOT NULL,
            tool_name TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'started',
            summary TEXT NOT NULL DEFAULT '',
            source_data JSON DEFAULT '[]',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            completed_at DATETIME
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_artifacts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_run_id INTEGER NOT NULL,
            kind TEXT NOT NULL,
            title TEXT NOT NULL DEFAULT '',
            content TEXT NOT NULL DEFAULT '',
            payload JSON DEFAULT '{}',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    _create_index_if_missing(conn, "ix_assistant_task_run_conversation_created",
                             "CREATE INDEX ix_assistant_task_run_conversation_created ON assistant_task_runs(conversation_id, created_at)")
    _create_index_if_missing(conn, "ix_assistant_task_run_status_created",
                             "CREATE INDEX ix_assistant_task_run_status_created ON assistant_task_runs(status, created_at)")
    _create_index_if_missing(conn, "ix_assistant_task_step_run_order",
                             "CREATE INDEX ix_assistant_task_step_run_order ON assistant_task_steps(task_run_id, step_index)")
    _create_index_if_missing(conn, "ix_assistant_tool_invocation_run",
                             "CREATE INDEX ix_assistant_tool_invocation_run ON assistant_tool_invocations(task_run_id, created_at)")
    _create_index_if_missing(conn, "ix_assistant_artifact_run",
                             "CREATE INDEX ix_assistant_artifact_run ON assistant_artifacts(task_run_id, created_at)")


def _m123_assistant_approval_workflow(conn: Connection) -> None:
    """Add durable checkpoints, approval decisions and tool permission rules."""
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "checkpoint",
        "ALTER TABLE assistant_task_runs ADD COLUMN checkpoint JSON",
    )
    _add_column_if_missing(
        conn,
        "assistant_tool_invocations",
        "arguments",
        "ALTER TABLE assistant_tool_invocations ADD COLUMN arguments JSON DEFAULT '{}'",
    )
    _add_column_if_missing(
        conn,
        "assistant_tool_invocations",
        "risk",
        "ALTER TABLE assistant_tool_invocations ADD COLUMN risk TEXT NOT NULL DEFAULT 'read'",
    )
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_tool_approvals (
            id TEXT PRIMARY KEY,
            task_run_id INTEGER NOT NULL,
            call_id TEXT NOT NULL,
            tool_name TEXT NOT NULL,
            risk TEXT NOT NULL,
            arguments JSON DEFAULT '{}',
            presentation JSON DEFAULT '{}',
            status TEXT NOT NULL DEFAULT 'pending',
            expires_at DATETIME NOT NULL,
            decided_at DATETIME,
            decided_by TEXT,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_tool_permissions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            principal_scope TEXT NOT NULL DEFAULT 'local',
            selector_kind TEXT NOT NULL,
            selector_value TEXT NOT NULL,
            mode TEXT NOT NULL,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    _create_index_if_missing(
        conn,
        "ux_assistant_approval_run_call",
        "CREATE UNIQUE INDEX ux_assistant_approval_run_call "
        "ON assistant_tool_approvals(task_run_id, call_id)",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_approval_run_status",
        "CREATE INDEX ix_assistant_approval_run_status "
        "ON assistant_tool_approvals(task_run_id, status)",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_approval_pending_expiry",
        "CREATE INDEX ix_assistant_approval_pending_expiry "
        "ON assistant_tool_approvals(status, expires_at)",
    )
    _create_index_if_missing(
        conn,
        "ux_assistant_permission_selector",
        "CREATE UNIQUE INDEX ux_assistant_permission_selector "
        "ON assistant_tool_permissions(principal_scope, selector_kind, selector_value)",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_permission_principal",
        "CREATE INDEX ix_assistant_permission_principal "
        "ON assistant_tool_permissions(principal_scope)",
    )


def _m124_assistant_context_snapshots(conn: Connection) -> None:
    """Persist versioned context summaries without mutating chat messages."""
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_context_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            conversation_id INTEGER NOT NULL,
            version INTEGER NOT NULL,
            mode TEXT NOT NULL DEFAULT 'balanced',
            summary JSON NOT NULL DEFAULT '{}',
            covered_until_message_id INTEGER,
            source_message_count INTEGER NOT NULL DEFAULT 0,
            usage_before JSON NOT NULL DEFAULT '{}',
            usage_after JSON NOT NULL DEFAULT '{}',
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    _create_index_if_missing(
        conn,
        "ux_assistant_context_snapshot_version",
        "CREATE UNIQUE INDEX ux_assistant_context_snapshot_version "
        "ON assistant_context_snapshots(conversation_id, version)",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_context_snapshot_conversation_created",
        "CREATE INDEX ix_assistant_context_snapshot_conversation_created "
        "ON assistant_context_snapshots(conversation_id, created_at)",
    )


def _m125_assistant_task_protocol(conn: Connection) -> None:
    """Add optimistic-version metadata for durable task snapshots."""
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "state_version",
        "ALTER TABLE assistant_task_runs ADD COLUMN state_version INTEGER NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "current_step",
        "ALTER TABLE assistant_task_runs ADD COLUMN current_step INTEGER NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "last_event_id",
        "ALTER TABLE assistant_task_runs ADD COLUMN last_event_id TEXT NOT NULL DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "checkpoint_id",
        "ALTER TABLE assistant_task_runs ADD COLUMN checkpoint_id TEXT NOT NULL DEFAULT ''",
    )


def _m126_assistant_task_events(conn: Connection) -> None:
    """Persist replayable facts independently from the SSE connection."""
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "cancel_requested",
        "ALTER TABLE assistant_task_runs ADD COLUMN cancel_requested INTEGER NOT NULL DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "assistant_task_runs",
        "retry_count",
        "ALTER TABLE assistant_task_runs ADD COLUMN retry_count INTEGER NOT NULL DEFAULT 0",
    )
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_task_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_run_id INTEGER NOT NULL,
            sequence INTEGER NOT NULL,
            event_id TEXT NOT NULL,
            run_id TEXT,
            event_type TEXT NOT NULL,
            status TEXT,
            step_index INTEGER,
            data JSON DEFAULT '{}',
            occurred_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """))
    _create_index_if_missing(
        conn,
        "ux_assistant_task_event_sequence",
        "CREATE UNIQUE INDEX ux_assistant_task_event_sequence "
        "ON assistant_task_events(task_run_id, sequence)",
    )
    _create_index_if_missing(
        conn,
        "ux_assistant_task_event_id",
        "CREATE UNIQUE INDEX ux_assistant_task_event_id "
        "ON assistant_task_events(event_id)",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_task_event_run_sequence",
        "CREATE INDEX ix_assistant_task_event_run_sequence "
        "ON assistant_task_events(task_run_id, sequence)",
    )


def _m127_assistant_trace_metrics(conn: Connection) -> None:
    """Store lightweight assistant timing and provider usage summaries."""
    for name, statement in (
        ("model", "ALTER TABLE assistant_task_runs ADD COLUMN model TEXT"),
        (
            "usage_source",
            "ALTER TABLE assistant_task_runs ADD COLUMN usage_source TEXT NOT NULL DEFAULT 'unknown'",
        ),
        (
            "input_tokens",
            "ALTER TABLE assistant_task_runs ADD COLUMN input_tokens INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "output_tokens",
            "ALTER TABLE assistant_task_runs ADD COLUMN output_tokens INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "total_tokens",
            "ALTER TABLE assistant_task_runs ADD COLUMN total_tokens INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "cached_input_tokens",
            "ALTER TABLE assistant_task_runs ADD COLUMN cached_input_tokens INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "reasoning_output_tokens",
            "ALTER TABLE assistant_task_runs ADD COLUMN reasoning_output_tokens INTEGER NOT NULL DEFAULT 0",
        ),
    ):
        _add_column_if_missing(conn, "assistant_task_runs", name, statement)
    for name, statement in (
        (
            "duration_ms",
            "ALTER TABLE assistant_tool_invocations ADD COLUMN duration_ms INTEGER NOT NULL DEFAULT 0",
        ),
        (
            "attempt_count",
            "ALTER TABLE assistant_tool_invocations ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 1",
        ),
        (
            "error_code",
            "ALTER TABLE assistant_tool_invocations ADD COLUMN error_code TEXT",
        ),
    ):
        _add_column_if_missing(conn, "assistant_tool_invocations", name, statement)


def _m128_assistant_trusted_results(conn: Connection) -> None:
    """Persist versioned assistant results and evidence observation times."""
    for name, statement in (
        (
            "result_schema_version",
            "ALTER TABLE assistant_task_runs ADD COLUMN result_schema_version INTEGER NOT NULL DEFAULT 1",
        ),
        (
            "result_data",
            "ALTER TABLE assistant_task_runs ADD COLUMN result_data JSON",
        ),
    ):
        _add_column_if_missing(conn, "assistant_task_runs", name, statement)
    _add_column_if_missing(
        conn,
        "assistant_tool_invocations",
        "observed_at",
        "ALTER TABLE assistant_tool_invocations ADD COLUMN observed_at DATETIME",
    )
    _add_column_if_missing(
        conn,
        "assistant_tool_invocations",
        "result_data",
        "ALTER TABLE assistant_tool_invocations ADD COLUMN result_data JSON",
    )
    _create_index_if_missing(
        conn,
        "ix_assistant_task_run_final_message",
        "CREATE INDEX ix_assistant_task_run_final_message ON assistant_task_runs(final_message_id)",
    )


def _m129_assistant_task_notifications(conn: Connection) -> None:
    conn.execute(text("""
        CREATE TABLE IF NOT EXISTS assistant_task_notifications (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            task_run_id INTEGER NOT NULL,
            event_sequence INTEGER NOT NULL,
            kind VARCHAR NOT NULL,
            read_at DATETIME,
            resolved_at DATETIME,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT ux_assistant_notification_event UNIQUE (task_run_id, event_sequence)
        )
    """))
    _create_index_if_missing(conn, "ix_assistant_notification_inbox", "CREATE INDEX ix_assistant_notification_inbox ON assistant_task_notifications(resolved_at, read_at, id)")
    _create_index_if_missing(conn, "ix_assistant_notification_task", "CREATE INDEX ix_assistant_notification_task ON assistant_task_notifications(task_run_id)")


def _m130_global_notifications(conn: Connection) -> None:
    from datetime import datetime
    from sqlalchemy.dialects.sqlite import insert
    from src.platform.persistence.models import NotificationEvent, NotificationReceipt

    NotificationEvent.__table__.create(conn, checkfirst=True)
    NotificationReceipt.__table__.create(conn, checkfirst=True)
    if not all(_has_table(conn, name) for name in ('assistant_task_notifications', 'assistant_task_runs', 'chat_conversations')):
        return
    expiry = "(SELECT MIN(a.expires_at) FROM assistant_tool_approvals a WHERE a.task_run_id=n.task_run_id AND a.status='pending')" if _has_table(conn, 'assistant_tool_approvals') else 'NULL'
    rows = conn.execute(text(f"""
        SELECT n.*, t.conversation_id, c.title, {expiry} AS approval_expires_at
        FROM assistant_task_notifications n
        JOIN assistant_task_runs t ON t.id = n.task_run_id
        JOIN chat_conversations c ON c.id = t.conversation_id
        ORDER BY n.id
    """)).mappings()
    for row in rows:
        def stamp(value):
            return datetime.fromisoformat(value) if isinstance(value, str) else value
        values = dict(id=row['id'], source='assistant', event_type=f"assistant_{row['kind']}",
                      severity='warning' if row['kind'] == 'failed' else 'info',
                      attention='action_required' if row['kind'] == 'awaiting_approval' else 'informational',
                      dedupe_key=f"assistant:{row['task_run_id']}:{row['event_sequence']}",
                      group_key=f"assistant:{row['task_run_id']}", subject_kind='assistant_task',
                      subject_id=str(row['task_run_id']), correlation_id=str(row['task_run_id']),
                      template_key=f"assistant_{row['kind']}", template_params={},
                      display_snapshot={'title': (row['title'] or '')[:200]},
                      actions=[dict(kind='assistant_conversation', conversation_id=row['conversation_id'], task_id=row['task_run_id'])],
                      toast_eligible=False, occurred_at=stamp(row['created_at']), resolved_at=stamp(row['resolved_at']),
                      expires_at=stamp(row['approval_expires_at']) if row['kind'] == 'awaiting_approval' else None)
        conn.execute(insert(NotificationEvent).values(**values).on_conflict_do_nothing(index_elements=['dedupe_key']))
        notification_id = conn.execute(text('SELECT id FROM notification_events WHERE dedupe_key=:key'), {'key': values['dedupe_key']}).scalar_one()
        conn.execute(insert(NotificationReceipt).values(notification_id=notification_id, recipient_key='installation:default',
                     read_at=stamp(row['read_at']), created_at=stamp(row['created_at']))
                     .on_conflict_do_nothing(index_elements=['notification_id', 'recipient_key']))


def _m131_assistant_conversation_titles(conn: Connection) -> None:
    _add_column_if_missing(conn, 'chat_conversations', 'title_source',
        "ALTER TABLE chat_conversations ADD COLUMN title_source TEXT NOT NULL DEFAULT 'legacy'")


def _m132_assistant_context_exports(conn: Connection) -> None:
    from src.platform.persistence.models import AssistantContextExport

    AssistantContextExport.__table__.create(conn, checkfirst=True)


def _m133_archive_idle_intraday_notifications(conn: Connection) -> None:
    from src.platform.scheduling.run_summary import is_idle_single_summary

    if not all(_has_table(conn, table) for table in (
        "agent_runs", "notification_events", "notification_receipts",
    )):
        return
    candidates = conn.execute(text("""
SELECT e.id, r.result
FROM notification_events e
JOIN agent_runs r ON e.subject_id = CAST(r.id AS TEXT)
WHERE e.source = 'agent' AND e.subject_kind = 'agent_run'
  AND e.event_type = 'agent_completed' AND e.attention = 'informational'
  AND r.agent_name = 'intraday_monitor' AND r.status = 'success'
  AND r.trigger_source = 'schedule'
  AND COALESCE(r.error, '') = ''
  AND COALESCE(r.notify_attempted, 0) = 0 AND COALESCE(r.notify_sent, 0) = 0
  AND r.result LIKE 'single mode executed 0, skipped %, total %'
""")).mappings().all()
    ids = [{"id": row["id"]} for row in candidates if is_idle_single_summary(row["result"])]
    if ids:
        # Retain both the source run and notification history. Archive only
        # proven idle notices, preserving any existing receipt timestamps.
        conn.execute(text("""
UPDATE notification_receipts
SET archived_at = COALESCE(archived_at, CURRENT_TIMESTAMP),
    read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE notification_id = :id
"""), ids)
        logger.info("Archived %s idle intraday notification events", len(ids))


def _m134_remove_manual_feedback(conn: Connection) -> None:
    # SQLite removes the tables' indexes with DROP TABLE. Automated prediction
    # and candidate outcomes remain the source of evaluation data.
    conn.execute(text("DROP TABLE IF EXISTS suggestion_feedback"))
    conn.execute(text("DROP TABLE IF EXISTS entry_candidate_feedback"))


def _m135_retire_unused_agents(conn: Connection) -> None:
    # Remove executable configuration and bindings, preserving reports and
    # run history so existing notification/report links remain readable.
    for table, column in (
        ("stock_agents", "agent_name"),
        ("notify_throttle", "agent_name"),
        ("agent_configs", "name"),
    ):
        if _has_table(conn, table):
            conn.execute(text(f"DELETE FROM {table} WHERE {column} IN ('chart_analyst', 'news_digest')"))


def _m136_paper_trading_settlement(conn: Connection) -> None:
    from src.platform.persistence.models import PaperTradingSettlement

    _add_column_if_missing(conn, "paper_trading_positions", "settlement_date",
        "ALTER TABLE paper_trading_positions ADD COLUMN settlement_date DATE")
    PaperTradingSettlement.__table__.create(conn, checkfirst=True)
    # Existing balances remain the opening settled funds. Do not reconstruct
    # outstanding proceeds from historical trades or rewrite realized P&L.


def _m137_stock_asset_type(conn: Connection) -> None:
    _add_column_if_missing(
        conn, "stocks", "asset_type",
        "ALTER TABLE stocks ADD COLUMN asset_type TEXT NOT NULL DEFAULT 'stock'",
    )
    if _has_table(conn, "stocks"):
        conn.execute(text("UPDATE stocks SET asset_type = 'etf' WHERE UPPER(name) LIKE '%ETF%'"))


def _m138_investment_research(conn: Connection) -> None:
    # Freeze this migration's schema without importing mutable business models.
    statements = (
        """CREATE TABLE IF NOT EXISTS research_runs (
            id VARCHAR NOT NULL PRIMARY KEY,
            trace_id VARCHAR NOT NULL,
            agent_name VARCHAR NOT NULL,
            scope_hash VARCHAR NOT NULL,
            engine VARCHAR NOT NULL,
            as_of VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            payload JSON,
            progress JSON,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            finished_at DATETIME
        )""",
        "CREATE INDEX IF NOT EXISTS ix_research_runs_trace_id ON research_runs (trace_id)",
        """CREATE TABLE IF NOT EXISTS research_artifacts (
            run_id VARCHAR NOT NULL,
            artifact_id VARCHAR NOT NULL,
            payload JSON NOT NULL,
            PRIMARY KEY (run_id, artifact_id)
        )""",
        """CREATE TABLE IF NOT EXISTS research_deliveries (
            run_id VARCHAR NOT NULL PRIMARY KEY,
            payload_hash VARCHAR NOT NULL,
            payload JSON NOT NULL,
            status VARCHAR NOT NULL
        )""",
        """CREATE TABLE IF NOT EXISTS research_notification_outbox (
            run_id VARCHAR NOT NULL,
            channel_key VARCHAR NOT NULL,
            status VARCHAR NOT NULL,
            policy_scope VARCHAR NOT NULL,
            ttl_minutes INTEGER NOT NULL,
            error VARCHAR,
            updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (run_id, channel_key)
        )""",
    )
    for statement in statements:
        conn.execute(text(statement))


def _m139_retire_session_legacy(conn: Connection) -> None:
    """Preserve settings/data while promoting all three session agents to graph execution."""
    if not _has_table(conn, "agent_configs"):
        return
    rows = conn.execute(text("SELECT id, name, config FROM agent_configs WHERE name IN ('daily_report', 'premarket_outlook', 'intraday_monitor')")).fetchall()
    for identity, name, value in rows:
        config = json.loads(value) if isinstance(value, str) else dict(value or {})
        graph = dict(config.get("research_graph") or {})
        graph["engine"] = "langgraph"
        config["research_graph"] = graph
        conn.execute(text("UPDATE agent_configs SET config=:config WHERE id=:id"),
                     {"id": identity, "config": json.dumps(config, ensure_ascii=False)})


def _m140_market_news_and_digest(conn: Connection) -> None:
    """事件驱动：市场新闻流 + AI 速览快照。"""
    if not _has_table(conn, "market_news"):
        conn.execute(
            text(
                """
CREATE TABLE market_news (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    digest TEXT NOT NULL,
    tags JSON,
    relation_level INTEGER DEFAULT 0,
    bullish_level INTEGER DEFAULT 0,
    relations_stocks JSON,
    news_time DATETIME NOT NULL,
    news_type VARCHAR DEFAULT 'news',
    news_md5 VARCHAR NOT NULL,
    sources VARCHAR DEFAULT 'ths',
    url VARCHAR DEFAULT '',
    analyzed INTEGER DEFAULT 0,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
            )
        )
        conn.execute(text("CREATE UNIQUE INDEX uq_market_news_md5 ON market_news(news_md5)"))
        conn.execute(text("CREATE INDEX ix_market_news_time ON market_news(news_time)"))
    if not _has_table(conn, "news_digest"):
        conn.execute(
            text(
                """
CREATE TABLE news_digest (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    generated_at DATETIME NOT NULL,
    window_start DATETIME NOT NULL,
    window_end DATETIME NOT NULL,
    news_count INTEGER DEFAULT 0,
    title VARCHAR DEFAULT '',
    headlines JSON,
    highlights JSON,
    model VARCHAR DEFAULT '',
    trigger_type VARCHAR DEFAULT 'auto'
)
"""
            )
        )
        conn.execute(text("CREATE INDEX ix_news_digest_generated_at ON news_digest(generated_at)"))


def _m141_llm_token_usage(conn: Connection) -> None:
    """LLM Token 使用量明细表（对齐 AlphaLom token 统计）。"""
    if _has_table(conn, "llm_token_usage"):
        return
    conn.execute(
        text(
            """
CREATE TABLE llm_token_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id INTEGER,
    scene VARCHAR(64),
    platform VARCHAR(64),
    model VARCHAR(128) NOT NULL DEFAULT '',
    prompt_tokens INTEGER DEFAULT 0,
    completion_tokens INTEGER DEFAULT 0,
    total_tokens INTEGER DEFAULT 0,
    input_text TEXT,
    output_text TEXT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
        )
    )
    conn.execute(text("CREATE INDEX ix_llm_token_usage_created_at ON llm_token_usage(created_at)"))
    conn.execute(text("CREATE INDEX ix_llm_token_usage_scene ON llm_token_usage(scene)"))
    conn.execute(text("CREATE INDEX ix_llm_token_usage_model ON llm_token_usage(model)"))


# 已知会写入中文的 JSON 列；SQLAlchemy 默认 ensure_ascii=True 会落成 \uXXXX，Navicat 看起来像乱码。
_JSON_UNICODE_ESCAPE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("market_news", "tags"),
    ("market_news", "relations_stocks"),
    ("news_digest", "headlines"),
    ("news_digest", "highlights"),
    ("entry_candidates", "evidence"),
    ("entry_candidates", "plan"),
    ("entry_candidates", "meta"),
    ("entry_candidates", "strategy_tags"),
    ("strategy_signal_runs", "evidence"),
    ("strategy_signal_runs", "payload"),
    ("strategy_factor_snapshots", "factor_payload"),
    ("stock_suggestions", "meta"),
    ("stock_context_snapshots", "payload"),
    ("stock_context_snapshots", "quality"),
    ("data_sources", "config"),
    ("data_sources", "test_symbols"),
    ("agent_context_runs", "context_payload"),
    ("assistant_task_runs", "context"),
    ("assistant_task_runs", "result_data"),
    ("assistant_task_events", "data"),
    ("assistant_tool_invocations", "arguments"),
    ("assistant_tool_invocations", "source_data"),
    ("assistant_tool_invocations", "result_data"),
    ("notification_events", "display_snapshot"),
    ("notification_events", "template_params"),
    ("notification_events", "actions"),
)


def _rewrite_json_unicode_escapes(conn: Connection, table: str, column: str) -> int:
    if not _has_table(conn, table) or not _has_column(conn, table, column):
        return 0
    rows = conn.execute(text(f"SELECT rowid AS rid, {column} AS payload FROM {table}")).mappings().all()
    changed = 0
    for row in rows:
        raw = row["payload"]
        if not isinstance(raw, str) or "\\u" not in raw:
            continue
        try:
            parsed = json.loads(raw)
        except Exception:
            continue
        rewritten = json.dumps(parsed, ensure_ascii=False)
        if rewritten == raw:
            continue
        conn.execute(
            text(f"UPDATE {table} SET {column} = :payload WHERE rowid = :rid"),
            {"payload": rewritten, "rid": row["rid"]},
        )
        changed += 1
    if changed:
        logger.info("JSON 中文回写 %s.%s: %s 行", table, column, changed)
    return changed


def _m143_scheduler_job_runs(conn: Connection) -> None:
    """系统调度任务执行历史表。"""
    if not _has_table(conn, "scheduler_job_runs"):
        conn.execute(
            text(
                """
CREATE TABLE scheduler_job_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scheduler_name TEXT NOT NULL DEFAULT '',
    job_id TEXT NOT NULL DEFAULT '',
    trigger_source TEXT DEFAULT 'schedule',
    status TEXT NOT NULL DEFAULT 'success',
    summary JSON,
    error TEXT DEFAULT '',
    duration_ms INTEGER DEFAULT 0,
    started_at DATETIME,
    finished_at DATETIME,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
            )
        )
    _create_index_if_missing(
        conn,
        "ix_scheduler_job_runs_created",
        "CREATE INDEX ix_scheduler_job_runs_created ON scheduler_job_runs(created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_scheduler_job_runs_scheduler_job",
        "CREATE INDEX ix_scheduler_job_runs_scheduler_job ON scheduler_job_runs(scheduler_name, job_id, created_at)",
    )
    _create_index_if_missing(
        conn,
        "ix_scheduler_job_runs_status_created",
        "CREATE INDEX ix_scheduler_job_runs_status_created ON scheduler_job_runs(status, created_at)",
    )


def _m144_scheduler_job_configs(conn: Connection) -> None:
    """系统调度任务可编辑配置。"""
    if not _has_table(conn, "scheduler_job_configs"):
        conn.execute(
            text(
                """
CREATE TABLE scheduler_job_configs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scheduler_name TEXT NOT NULL DEFAULT '',
    job_id TEXT NOT NULL DEFAULT '',
    schedule_expr TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN DEFAULT 1,
    label TEXT DEFAULT '',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(scheduler_name, job_id)
)
"""
            )
        )
    _create_index_if_missing(
        conn,
        "ix_scheduler_job_configs_scheduler",
        "CREATE INDEX ix_scheduler_job_configs_scheduler ON scheduler_job_configs(scheduler_name)",
    )


def _m145_schema_table_comments(conn: Connection) -> None:
    """SQLite 无表 COMMENT：建说明表 + 中文视图，并写入当前表用途。"""
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS schema_table_comments (
    table_name VARCHAR PRIMARY KEY,
    category VARCHAR NOT NULL DEFAULT '',
    comment TEXT NOT NULL DEFAULT '',
    updated_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
        )
    )
    conn.execute(text('DROP VIEW IF EXISTS "表说明"'))
    conn.execute(
        text(
            """
CREATE VIEW "表说明" AS
SELECT table_name AS 表名, category AS 分组, comment AS 说明
FROM schema_table_comments
ORDER BY category, table_name
"""
        )
    )
    from src.platform.persistence.table_comments import TABLE_COMMENTS

    for table_name, category, comment in TABLE_COMMENTS:
        conn.execute(
            text(
                """
INSERT INTO schema_table_comments(table_name, category, comment)
VALUES(:table_name, :category, :comment)
ON CONFLICT(table_name) DO UPDATE SET
    category = excluded.category,
    comment = excluded.comment,
    updated_at = CURRENT_TIMESTAMP
"""
            ),
            {
                "table_name": table_name,
                "category": category,
                "comment": comment,
            },
        )


def _m146_drop_news_cache(conn: Connection) -> None:
    """事件驱动已改用 market_news，删除不再写入的旧 news_cache。"""
    if _has_table(conn, "news_cache"):
        conn.execute(text("DROP TABLE news_cache"))
    if _has_table(conn, "schema_table_comments"):
        conn.execute(
            text("DELETE FROM schema_table_comments WHERE table_name = 'news_cache'")
        )


def _m148_news_retry_and_digest_hash(conn: Connection) -> None:
    """分析失败计数 + 速览输入指纹，避免反复打同一条 / 重复生成速览。"""
    _add_column_if_missing(
        conn,
        "market_news",
        "analyze_fail_count",
        "ALTER TABLE market_news ADD COLUMN analyze_fail_count INTEGER DEFAULT 0",
    )
    _add_column_if_missing(
        conn,
        "news_digest",
        "input_hash",
        "ALTER TABLE news_digest ADD COLUMN input_hash VARCHAR DEFAULT ''",
    )


def _m149_market_news_raw_text(conn: Connection) -> None:
    """保留来源原文；分析只改写 digest。未分析的旧行 digest 仍是原文，顺手回填。"""
    _add_column_if_missing(
        conn,
        "market_news",
        "raw_text",
        "ALTER TABLE market_news ADD COLUMN raw_text TEXT DEFAULT ''",
    )
    if _has_table(conn, "market_news"):
        conn.execute(
            text(
                "UPDATE market_news SET raw_text = digest "
                "WHERE analyzed = 0 AND (raw_text IS NULL OR raw_text = '')"
            )
        )


def _m150_relabel_ths_reports(conn: Connection) -> None:
    """旧规则把含「公告」的同花顺快讯也标成研报；只保留正文/原文含「研报」的。"""
    if not _has_table(conn, "market_news"):
        return
    raw_text_clause = (
        "AND COALESCE(raw_text, '') NOT LIKE '%研报%'"
        if _has_column(conn, "market_news", "raw_text")
        else ""
    )
    conn.execute(
        text(
            "UPDATE market_news SET news_type = 'news' "
            "WHERE sources = 'ths' AND news_type = 'report' "
            "AND COALESCE(digest, '') NOT LIKE '%研报%' "
            f"{raw_text_clause}"
        )
    )


def _m151_discard_neutral_news(conn: Connection) -> None:
    """中性新闻（已分析且 bullish_level=0）改为直接删除，并留去重键防止重复入库。"""
    if not _has_table(conn, "market_news_discards"):
        conn.execute(
            text(
                """
CREATE TABLE market_news_discards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    news_md5 VARCHAR NOT NULL,
    url VARCHAR DEFAULT '',
    discarded_at DATETIME DEFAULT CURRENT_TIMESTAMP
)
"""
            )
        )
    _create_index_if_missing(
        conn,
        "ix_market_news_discards_news_md5",
        "CREATE UNIQUE INDEX ix_market_news_discards_news_md5 ON market_news_discards(news_md5)",
    )
    _create_index_if_missing(
        conn,
        "ix_market_news_discards_url",
        "CREATE INDEX ix_market_news_discards_url ON market_news_discards(url)",
    )
    _create_index_if_missing(
        conn,
        "ix_market_news_discards_discarded_at",
        "CREATE INDEX ix_market_news_discards_discarded_at ON market_news_discards(discarded_at)",
    )
    if not _has_table(conn, "market_news"):
        return
    neutral = "analyzed = 1 AND COALESCE(bullish_level, 0) = 0"
    conn.execute(
        text(
            "INSERT OR IGNORE INTO market_news_discards(news_md5, url) "
            f"SELECT news_md5, COALESCE(url, '') FROM market_news WHERE {neutral}"
        )
    )
    conn.execute(text(f"DELETE FROM market_news WHERE {neutral}"))


def _m152_discard_weak_signal_news(conn: Connection) -> None:
    """利多利空 ±1 视同中性：已分析的一并删除并留去重键。"""
    if not _has_table(conn, "market_news") or not _has_table(conn, "market_news_discards"):
        return
    weak = "analyzed = 1 AND ABS(COALESCE(bullish_level, 0)) < 2"
    conn.execute(
        text(
            "INSERT OR IGNORE INTO market_news_discards(news_md5, url) "
            f"SELECT news_md5, COALESCE(url, '') FROM market_news WHERE {weak}"
        )
    )
    conn.execute(text(f"DELETE FROM market_news WHERE {weak}"))


NEWS_DUPLICATE_WINDOW_HOURS = 12


def _parse_sqlite_datetime(value) -> datetime | None:
    if value is None or isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value))
    except ValueError:
        return None


def _m153_news_title_dedupe(conn: Connection) -> None:
    """跨来源标题去重：补标题键，并删掉 12 小时内同标题的后到副本（保留最早一条）。"""
    _add_column_if_missing(
        conn,
        "market_news",
        "title_key",
        "ALTER TABLE market_news ADD COLUMN title_key VARCHAR DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "market_news_discards",
        "title_key",
        "ALTER TABLE market_news_discards ADD COLUMN title_key VARCHAR DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "market_news_discards",
        "news_time",
        "ALTER TABLE market_news_discards ADD COLUMN news_time DATETIME",
    )
    if _has_table(conn, "market_news"):
        _create_index_if_missing(
            conn,
            "ix_market_news_title_key",
            "CREATE INDEX ix_market_news_title_key ON market_news(title_key)",
        )
    if _has_table(conn, "market_news_discards"):
        _create_index_if_missing(
            conn,
            "ix_market_news_discards_title_key",
            "CREATE INDEX ix_market_news_discards_title_key ON market_news_discards(title_key)",
        )
    if not _has_table(conn, "market_news"):
        return

    raw_text_expr = "raw_text" if _has_column(conn, "market_news", "raw_text") else "''"
    rows = conn.execute(
        text(
            f"SELECT id, COALESCE(NULLIF({raw_text_expr}, ''), digest), news_time "
            "FROM market_news ORDER BY news_time, id"
        )
    ).fetchall()
    window = timedelta(hours=NEWS_DUPLICATE_WINDOW_HOURS)
    kept_times: dict[str, list[datetime]] = {}
    duplicate_ids: list[int] = []
    for row_id, source_text, raw_time in rows:
        key = news_title_key(source_text)
        conn.execute(
            text("UPDATE market_news SET title_key = :key WHERE id = :id"),
            {"key": key, "id": row_id},
        )
        moment = _parse_sqlite_datetime(raw_time)
        if not key or moment is None:
            continue
        earlier = kept_times.setdefault(key, [])
        if any(abs(moment - seen) <= window for seen in earlier):
            duplicate_ids.append(int(row_id))
        else:
            earlier.append(moment)
    for row_id in duplicate_ids:
        conn.execute(text("DELETE FROM market_news WHERE id = :id"), {"id": row_id})
    if duplicate_ids:
        logger.info("跨来源同标题新闻去重：删除 %s 条后到副本", len(duplicate_ids))


def _m154_news_similar_title_dedupe(conn: Connection) -> None:
    """标题去重从「完全相同」放宽到「相似」：清掉 12 小时内相似标题的后到副本（保留最早一条）。"""
    if not _has_table(conn, "market_news") or not _has_column(conn, "market_news", "title_key"):
        return
    rows = conn.execute(
        text(
            "SELECT id, title_key, news_time FROM market_news "
            "WHERE COALESCE(title_key, '') <> '' ORDER BY news_time, id"
        )
    ).fetchall()
    window = timedelta(hours=NEWS_DUPLICATE_WINDOW_HOURS)
    kept: list[tuple[str, datetime]] = []
    duplicate_ids: list[int] = []
    for row_id, key, raw_time in rows:
        moment = _parse_sqlite_datetime(raw_time)
        if moment is None:
            continue
        nearby = [seen_key for seen_key, seen_time in kept if abs(moment - seen_time) <= window]
        if has_similar_title(key, nearby):
            duplicate_ids.append(int(row_id))
        else:
            kept.append((key, moment))
    for row_id in duplicate_ids:
        conn.execute(text("DELETE FROM market_news WHERE id = :id"), {"id": row_id})
    if duplicate_ids:
        logger.info("相似标题新闻去重：删除 %s 条后到副本", len(duplicate_ids))


def _m147_market_news_reasons(conn: Connection) -> None:
    """分析理由落库，供事件驱动页展开查看。"""
    _add_column_if_missing(
        conn,
        "market_news",
        "bullish_level_reason",
        "ALTER TABLE market_news ADD COLUMN bullish_level_reason TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "market_news",
        "relation_reason",
        "ALTER TABLE market_news ADD COLUMN relation_reason TEXT DEFAULT ''",
    )


def _m142_json_store_chinese(conn: Connection) -> None:
    """把历史 JSON 中的 \\uXXXX 转义回写为可读中文（ensure_ascii=False）。"""
    total = 0
    for table, column in _JSON_UNICODE_ESCAPE_COLUMNS:
        total += _rewrite_json_unicode_escapes(conn, table, column)
    logger.info("JSON 中文回写完成，合计 %s 行", total)


def _m155_market_news_pending_index(conn: Connection) -> None:
    """待分析积压统计/补扫走 (analyzed, news_time) 复合索引，避免全表扫。"""
    if not _has_table(conn, "market_news"):
        return
    _create_index_if_missing(
        conn,
        "ix_market_news_pending",
        "CREATE INDEX ix_market_news_pending ON market_news(analyzed, news_time)",
    )


def _m156_point_in_time_frozen(conn: Connection) -> None:
    """机会链路的 point-in-time 冻结列 + 补位回扫索引。

    - ``frozen``：记录当日首个"盘中轮次"的最终判定，评估只认这一份，
      消除"当天 22:00 收盘后重刷覆盖同一个 snapshot_date"造成的前视偏差。
    - ``ix_entry_candidate_symbol_date``：``_load_kline_fallbacks`` 按股票代码
      IN + 快照日期回扫历史 K 线，此前缺索引只能全表扫。
    """
    _add_column_if_missing(
        conn,
        "entry_candidates",
        "frozen",
        "ALTER TABLE entry_candidates ADD COLUMN frozen TEXT DEFAULT '{}'",
    )
    _add_column_if_missing(
        conn,
        "strategy_signal_runs",
        "frozen",
        "ALTER TABLE strategy_signal_runs ADD COLUMN frozen TEXT DEFAULT '{}'",
    )
    _create_index_if_missing(
        conn,
        "ix_entry_candidate_symbol_date",
        "CREATE INDEX ix_entry_candidate_symbol_date "
        "ON entry_candidates(stock_symbol, snapshot_date)",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_signal_symbol_date",
        "CREATE INDEX ix_strategy_signal_symbol_date "
        "ON strategy_signal_runs(stock_symbol, snapshot_date)",
    )


def _m157_signal_actionable(conn: Connection) -> None:
    """把"可执行"从 rank_score 里拆出来，作为独立布尔列。

    改造前 ``active + buy`` 的行一律被当作"可执行"，但缺个股直接新闻的行会被
    扣分封顶到 74（低于 75 的可执行门槛），于是页面"可执行 N 只"里混着 74 分的票，
    而 ``rank_score >= 75`` 这个不变量同时被打破。现在：
    ``actionable`` = status=active + buy/add + 有入场区间 + 计划质量达标 + 无新闻门槛，
    统计、排序、前端徽标统一读它，rank_score 只表示排序分。
    """
    _add_column_if_missing(
        conn,
        "strategy_signal_runs",
        "actionable",
        "ALTER TABLE strategy_signal_runs ADD COLUMN actionable BOOLEAN DEFAULT 0",
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_signal_snapshot_actionable",
        "CREATE INDEX ix_strategy_signal_snapshot_actionable "
        "ON strategy_signal_runs(snapshot_date, actionable)",
    )
    # 历史回填：没有 payload 可判新闻门槛，按 status/action/区间保守回填。
    conn.execute(
        text(
            "UPDATE strategy_signal_runs SET actionable = 1 "
            "WHERE status = 'active' AND action IN ('buy', 'add') "
            "AND entry_low IS NOT NULL AND entry_high IS NOT NULL "
            "AND COALESCE(plan_quality, 0) >= 90"
        )
    )


def _m158_news_title_key_extend(conn: Connection) -> None:
    """标题键改为「首句过短时累积后续句子」，并回填历史空键 + 清掉暴露出的副本。

    原实现首句不足 8 字直接返回空串，「利好来了！北京，重磅发布！事关氢能产业」
    这类标题因此完全不参与跨来源判重：实测同一事件（北京氢能方案）被两个来源
    各分析了一次、页面上两条都在。回填后按「发布时间 / 入库时间」双窗口重排一次，
    把已存在的副本清掉（保留最早入库的一条）。
    """
    if not _has_table(conn, "market_news") or not _has_column(conn, "market_news", "title_key"):
        return
    raw_expr = "raw_text" if _has_column(conn, "market_news", "raw_text") else "''"
    created_expr = "created_at" if _has_column(conn, "market_news", "created_at") else "NULL"
    rows = conn.execute(
        text(
            f"SELECT id, COALESCE(NULLIF({raw_expr}, ''), digest), news_time, {created_expr} "
            "FROM market_news WHERE COALESCE(title_key, '') = '' ORDER BY id"
        )
    ).fetchall()
    filled = 0
    for row_id, source_text, _news_time, _created_at in rows:
        key = news_title_key(source_text)
        if not key:
            continue
        conn.execute(
            text("UPDATE market_news SET title_key = :key WHERE id = :id"),
            {"key": key, "id": row_id},
        )
        filled += 1
    if filled:
        logger.info("标题键回填：%s 条原本为空", filled)

    rows = conn.execute(
        text(
            "SELECT id, title_key, news_time, created_at FROM market_news "
            "WHERE COALESCE(title_key, '') <> '' ORDER BY id"
        )
    ).fetchall()
    window = timedelta(hours=NEWS_DUPLICATE_WINDOW_HOURS)
    kept: list[tuple[str, datetime, datetime]] = []
    duplicate_ids: list[int] = []
    for row_id, key, raw_time, raw_created in rows:
        moment = _parse_sqlite_datetime(raw_time)
        ingested = _parse_sqlite_datetime(raw_created) or moment
        if moment is None:
            continue
        nearby = [
            seen_key
            for seen_key, seen_time, seen_ingested in kept
            if abs(moment - seen_time) <= window or abs(ingested - seen_ingested) <= window
        ]
        if has_similar_title(key, nearby):
            duplicate_ids.append(int(row_id))
        else:
            kept.append((key, moment, ingested))
    for row_id in duplicate_ids:
        conn.execute(text("DELETE FROM market_news WHERE id = :id"), {"id": row_id})
    if duplicate_ids:
        logger.info("标题键回填后去重：删除 %s 条后到副本", len(duplicate_ids))


def _m159_strategy_benchmark(conn: Connection) -> None:
    """给后验加基准对照：信号自己赚多少不算数，比同期基准多赚多少才算 alpha。

    改造前 ``strategy_outcomes`` 只存信号自己的收益，没有任何对照物。42 条信号
    平均 +2% 时无法判断这是选股能力还是大盘上涨——本次会话核查时 ``strategy_outcomes``
    是 0 行，连"平均收益是多少"都还没有，更没有能力回答"值不值得买"。

    这里建 ``strategy_benchmarks``，按 (snapshot_date, market, horizon) 存同期基准
    收益，并给 outcome 加 ``benchmark_return_pct`` / ``excess_return_pct`` 两列，
    汇总时不必再 join。

    基准标的用 510300（沪深300ETF）而不是 000300 指数：实测东财/同花顺都取不到
    000300 的日线（连接被断 / 404），510300 可稳定拉取，且它是实物 ETF、有真实
    成交价，跟踪误差在千分级，用来判断"有没有跑赢大盘"足够。
    """
    if not _has_table(conn, "strategy_outcomes"):
        return
    _add_column_if_missing(
        conn,
        "strategy_outcomes",
        "benchmark_return_pct",
        "ALTER TABLE strategy_outcomes ADD COLUMN benchmark_return_pct FLOAT",
    )
    _add_column_if_missing(
        conn,
        "strategy_outcomes",
        "excess_return_pct",
        "ALTER TABLE strategy_outcomes ADD COLUMN excess_return_pct FLOAT",
    )
    conn.execute(
        text(
            """
CREATE TABLE IF NOT EXISTS strategy_benchmarks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    snapshot_date VARCHAR NOT NULL,
    stock_market VARCHAR NOT NULL DEFAULT 'CN',
    horizon_days INTEGER NOT NULL,
    benchmark_symbol VARCHAR NOT NULL DEFAULT '',
    benchmark_base_price FLOAT,
    benchmark_end_price FLOAT,
    benchmark_return_pct FLOAT,
    target_date VARCHAR DEFAULT '',
    sample_size INTEGER NOT NULL DEFAULT 0,
    meta JSON,
    computed_at DATETIME,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_strategy_benchmark_key
        UNIQUE (snapshot_date, stock_market, horizon_days)
)
"""
        )
    )
    _create_index_if_missing(
        conn,
        "ix_strategy_benchmark_market_date",
        "CREATE INDEX ix_strategy_benchmark_market_date "
        "ON strategy_benchmarks(stock_market, snapshot_date)",
    )


def _m160_factor_calibration_honesty(conn: Connection) -> None:
    """清掉 factor_weights 里"零样本却写着已标定"的假时间戳。

    旧实现每轮标定都无条件写 ``last_calibrated_at``，于是 15 行
    （CN/HK/US × 5 因子）在 ``last_sample_size = 0``、``last_ic = null`` 的情况下
    全都带着当天时间戳。后果是：``strategy_outcomes`` 还是 0 行、IC 从来没算出来过，
    而运维/UI 看到的是"已标定，权重 1.0 是校准结果"，而不是"权重 1.0 是出厂默认"。

    这里把这类行改成 ``calibration_status = "never_calibrated"`` 并移除假时间戳，
    真正用样本校准过的行（``last_sample_size > 0``）保持原样。
    """
    if not _has_table(conn, "factor_weights"):
        return
    rows = conn.execute(text("SELECT id, meta FROM factor_weights")).fetchall()
    fixed = 0
    for row_id, raw in rows:
        if not raw:
            continue
        try:
            meta = json.loads(raw) if isinstance(raw, str) else dict(raw)
        except (TypeError, ValueError):
            continue
        if not isinstance(meta, dict) or meta.get("last_calibrated_at") is None:
            continue
        if meta.get("last_sample_size"):
            continue  # 真有样本，保留真实标定记录
        meta.pop("last_calibrated_at", None)
        meta["calibration_status"] = "never_calibrated"
        meta["last_skip_reason"] = "backfill:no_samples_recorded"
        conn.execute(
            text("UPDATE factor_weights SET meta = :meta WHERE id = :id"),
            {"meta": json.dumps(meta, ensure_ascii=False), "id": int(row_id)},
        )
        fixed += 1
    if fixed:
        logger.info("清理零样本假标定时间戳：%s 行", fixed)


def _m161_refresh_table_comments(conn: Connection) -> None:
    """把新增表的用途补进 schema_table_comments。

    m145 只覆盖当时的表；之后新增的 ORM 表不会自动进说明表，
    ``test_table_comments_cover_all_mapped_tables`` 会拦住这种漂移。
    这里按当前 TABLE_COMMENTS 全量 upsert（幂等），保证「表说明」视图不漏表。
    """
    if not _has_table(conn, "schema_table_comments"):
        return
    from src.platform.persistence.table_comments import TABLE_COMMENTS

    for table_name, category, comment in TABLE_COMMENTS:
        conn.execute(
            text(
                """
INSERT INTO schema_table_comments(table_name, category, comment, updated_at)
VALUES (:table_name, :category, :comment, CURRENT_TIMESTAMP)
ON CONFLICT(table_name) DO UPDATE SET
    category = excluded.category,
    comment = excluded.comment,
    updated_at = CURRENT_TIMESTAMP
"""
            ),
            {"table_name": table_name, "category": category, "comment": comment},
        )


def _m162_drop_wallstreet_event_news(conn: Connection) -> None:
    """下线「华尔街见闻」事件驱动源。

    该源是热榜接口，实测中位延迟 133 分钟（其余源均在 15 分钟内），且偏全球宏观，
    与 A 股事件驱动的目标不符，已从 ``NEWS_SOURCE_SPECS`` 与 seed 中移除。
    老库里残留的 ``type='event_news' AND provider='wallstreet'`` 行必须一并删掉，
    否则 ``load_news_sources`` 读到它只会得到「未实现」的空采集。
    """
    if not _has_table(conn, "data_sources"):
        return
    result = conn.execute(
        text(
            "DELETE FROM data_sources "
            "WHERE type = 'event_news' AND provider = 'wallstreet'"
        )
    )
    if result.rowcount:
        logger.info("下线华尔街见闻事件驱动源：删除 %s 条配置", result.rowcount)


def _m164_normalize_datasource_priority(conn: Connection) -> None:
    """把每个分组内的 priority 归一化成 0/10/20…

    「上移/下移」的实现一开始是交换相邻两条的 priority，这在组内出现相同值时
    完全失效（交换两个 5 还是 5，顺序不变，用户点了没反应）。库里 kline、quote、
    flash_news、event_news 都存在重复值。这里按页面实际显示顺序
    （priority, id）重排为 0/10/20…，既消除重复又不改变用户看到的先后。
    """
    if not _has_table(conn, "data_sources"):
        return
    rows = conn.execute(
        text("SELECT id, type FROM data_sources ORDER BY type, priority, id")
    ).all()
    if not rows:
        return
    position: dict[str, int] = {}
    updates: list[tuple[int, int]] = []
    for row in rows:
        idx = position.get(row.type, 0)
        position[row.type] = idx + 1
        updates.append((idx * 10, row.id))
    conn.execute(
        text("UPDATE data_sources SET priority = :priority WHERE id = :id"),
        [{"priority": p, "id": i} for p, i in updates],
    )
    logger.info("数据源优先级归一化：%s 条记录按组重排为 0/10/20…", len(updates))


def _m165_clean_news_relation_codes(conn: Connection) -> None:
    """按当前口径重写存量新闻的 relations_stocks，清掉非 A 股代码。

    A 股/场内基金的代码校验（``news_store.merge_stocks``）是 2026-11-03 才加上的，
    之前入库的行里混着港股（00700）、美股（NVDA）、商品合约（ag9999）以及伪造
    代码，实测占全部关联代码的 11.8%。这些代码既不能做行情联动，也会把字段语义
    污染成「杂项列表」。这里用同一套 merge_stocks 重写历史行，保证历史数据与
    实时链路口径一致；已合规的行原样保留，重复执行幂等。
    """
    if not _has_table(conn, "market_news"):
        return
    # 延迟导入：news_store 依赖 database 模块，顶层导入会形成循环。
    from src.modules.market.news_store import merge_stocks

    rows = conn.execute(
        text(
            "SELECT id, relations_stocks FROM market_news "
            "WHERE relations_stocks IS NOT NULL AND relations_stocks <> ''"
        )
    ).all()
    updates: list[dict] = []
    for news_id, raw in rows:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            continue
        if not isinstance(parsed, list):
            continue
        cleaned = merge_stocks(parsed)
        if cleaned == parsed:
            continue
        updates.append({"id": news_id, "stocks": json.dumps(cleaned, ensure_ascii=False)})
    if not updates:
        return
    conn.execute(
        text("UPDATE market_news SET relations_stocks = :stocks WHERE id = :id"),
        updates,
    )
    logger.info("存量新闻关联代码清洗：重写 %s 条", len(updates))


# 存量重复清理的判重窗口：与实时链路一致（预判重索引与快照索引都按 12 小时开窗）。
_DEDUPE_WINDOW_SECONDS = 12 * 3600
# 多公司/多事件的汇总稿：删掉会连带丢掉别家公司的信息，既不合并也不删。
_DEDUPE_ROUNDUP_MARKERS = (
    "家公司", "汇总", "盘点", "一览", "集锦", "等多只", "等多支", "多只股票", "只股票涨停",
)


def _ensure_market_news_discards_audit_columns(conn: Connection) -> None:
    """兜底补齐 market_news_discards 的 digest / reason 审计列（历史库在 v151 建表时不含这两列）。"""
    if not _has_table(conn, "market_news_discards"):
        return
    _add_column_if_missing(
        conn,
        "market_news_discards",
        "digest",
        "ALTER TABLE market_news_discards ADD COLUMN digest TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "market_news_discards",
        "reason",
        "ALTER TABLE market_news_discards ADD COLUMN reason VARCHAR DEFAULT ''",
    )


def _m166_merge_duplicate_news(conn: Connection) -> None:
    """清理存量重复新闻：12 小时窗口内正文判重，每簇保留信息量最大的一条。

    背景：入库判重原先读 ``digest``，而 ``digest`` 会被 LLM 改写成摘要，与原文差异
    很大，已分析的老新闻挡不住后到的转载，实测 9% 的行是同一事件。这里用与实时
    链路完全相同的 ``contents_duplicate`` 回扫历史数据。

    保守原则（删错的代价远大于留重）：
    - 判重本身已要求量化事实不矛盾、主体可对齐（见 ``news_keys.contents_duplicate``）；
    - 多公司汇总稿不参与合并，避免删掉别家公司的信息；
    - 被删行的量化事实若在保留行里找不到，就不删；
    - 被删行写入 ``market_news_discards``（reason='duplicate_cleanup'），下一轮采集
      不会再抓回同一条，也保留 md5 / url / 标题 / 正文供审计。
    重复执行幂等：第二次跑时重复行已经删除，不会产生新的删除。
    """
    if not _has_table(conn, "market_news"):
        return
    _ensure_market_news_discards_audit_columns(conn)
    # 延迟导入：news_store 依赖 database 模块，顶层导入会形成循环。
    from src.modules.market.news_store import merge_stocks

    rows = conn.execute(
        text(
            "SELECT id, news_time, analyzed, relation_level, relation_reason, "
            "bullish_level, bullish_level_reason, relations_stocks, "
            "COALESCE(NULLIF(raw_text, ''), digest) AS body, digest, "
            "COALESCE(url, '') AS url, news_md5, COALESCE(title_key, '') AS title_key "
            "FROM market_news ORDER BY news_time, id"
        )
    ).all()

    def moment(value) -> datetime | None:
        if isinstance(value, datetime):
            return value.replace(tzinfo=None)
        if not value:
            return None
        try:
            return datetime.fromisoformat(str(value).replace("Z", "")).replace(tzinfo=None)
        except ValueError:
            return None

    def parse_stocks(raw) -> list:
        if isinstance(raw, list):
            return raw
        if not isinstance(raw, str) or not raw:
            return []
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return []
        return parsed if isinstance(parsed, list) else []

    items: list[dict] = []
    for row in rows:
        when = moment(row.news_time)
        if when is None:
            continue
        body = row.body or ""
        items.append({
            "id": row.id,
            "when": when,
            "analyzed": int(row.analyzed or 0),
            "stocks": row.relations_stocks,
            "body": body,
            "digest": row.digest or "",
            "url": row.url or "",
            "news_md5": row.news_md5,
            "title_key": row.title_key or news_title_key(body),
            "sig": content_signature(body),
            "relation_level": row.relation_level,
            "relation_reason": row.relation_reason or "",
            "bullish_level": row.bullish_level,
            "bullish_level_reason": row.bullish_level_reason or "",
            "roundup": any(m in (row.digest or "") for m in _DEDUPE_ROUNDUP_MARKERS),
        })

    parent = {item["id"]: item["id"] for item in items}

    def find(node: int) -> int:
        while parent[node] != node:
            parent[node] = parent[parent[node]]
            node = parent[node]
        return node

    def union(left: int, right: int) -> None:
        root_left, root_right = find(left), find(right)
        if root_left != root_right:
            parent[max(root_left, root_right)] = min(root_left, root_right)

    for i, first in enumerate(items):
        for second in items[i + 1:]:
            if (second["when"] - first["when"]).total_seconds() > _DEDUPE_WINDOW_SECONDS:
                break
            if contents_duplicate(first["sig"], second["sig"]):
                union(first["id"], second["id"])

    clusters: dict[int, list[dict]] = {}
    for item in items:
        clusters.setdefault(find(item["id"]), []).append(item)

    def coverage(member: dict, members: list[dict]) -> int:
        """该行覆盖了簇内多少条量化事实——覆盖越多，删掉其它行的信息损失越小。"""
        return sum(
            len(member["sig"].quantities & other["sig"].quantities)
            for other in members
            if other is not member
        )

    def keeper_key(member: dict) -> tuple:
        return (
            member["analyzed"],
            bool(str(member["stocks"] or "").strip()),
            len(member["body"]),
            -member["id"],
        )

    def analysis_key(member: dict) -> tuple:
        return (
            member["analyzed"],
            bool(str(member["stocks"] or "").strip()),
            len(member["relation_reason"]) + len(member["bullish_level_reason"]),
            -member["id"],
        )

    removals: list[dict] = []
    analysis_updates: list[dict] = []
    for members in clusters.values():
        # 汇总稿是「多事件摘要」，合并会破坏它的覆盖面，删除会丢别家公司的信息。
        plain = [member for member in members if not member["roundup"]]
        if len(plain) < 2:
            continue
        keeper = max(plain, key=lambda m: (coverage(m, plain),) + keeper_key(m))
        if not keeper["analyzed"]:
            donors = [m for m in plain if m["analyzed"]]
            if donors:
                donor = max(donors, key=analysis_key)
                stocks = merge_stocks(
                    *(parse_stocks(m["stocks"]) for m in donors)
                )
                analysis_updates.append({
                    "id": keeper["id"],
                    "relation_level": donor["relation_level"],
                    "relation_reason": donor["relation_reason"],
                    "bullish_level": donor["bullish_level"],
                    "bullish_level_reason": donor["bullish_level_reason"],
                    "relations_stocks": json.dumps(stocks, ensure_ascii=False),
                })
        for member in plain:
            if member is keeper:
                continue
            # 被删行独有的量化事实（另一档涨跌幅、另一个金额）在保留行里没有 → 不删，
            # 否则等于把一次增量更新整段吞掉。
            if member["sig"].quantities - keeper["sig"].quantities:
                continue
            removals.append(member)

    if analysis_updates:
        conn.execute(
            text(
                "UPDATE market_news SET analyzed = 1, analyze_fail_count = 0, "
                "relation_level = :relation_level, relation_reason = :relation_reason, "
                "bullish_level = :bullish_level, bullish_level_reason = :bullish_level_reason, "
                "relations_stocks = :relations_stocks WHERE id = :id"
            ),
            analysis_updates,
        )
    if removals:
        conn.execute(
            text(
                "INSERT OR IGNORE INTO market_news_discards"
                "(news_md5, url, title_key, news_time, digest, reason, discarded_at) "
                "VALUES (:news_md5, :url, :title_key, :news_time, :digest, "
                "'duplicate_cleanup', datetime('now'))"
            ),
            [
                {
                    "news_md5": m["news_md5"],
                    "url": m["url"],
                    "title_key": m["title_key"],
                    "news_time": m["when"].strftime("%Y-%m-%d %H:%M:%S"),
                    "digest": m["digest"][:2000],
                }
                for m in removals
            ],
        )
        conn.execute(
            text("DELETE FROM market_news WHERE id = :id"),
            [{"id": m["id"]} for m in removals],
        )
    logger.info(
        "存量重复新闻清理：扫描 %s 条，删除重复 %s 条，回填分析 %s 条",
        len(items), len(removals), len(analysis_updates),
    )


def _m167_cap_relation_without_stock(conn: Connection) -> None:
    """没有关联标的的新闻，relation_level 封顶 1（宏观/指数级）。

    分析口径已改成「无标的就不保留个股级关联度」，但存量里有 415 行是 rel 2~9
    且空标的：这类行在按关联度排序/筛选时会被当成「有落地个股的强信号」，
    实际却说不出是哪只股票。统一压到 1，bullish 与 tags 不动。
    """
    if not _has_table(conn, "market_news"):
        return
    result = conn.execute(
        text(
            "UPDATE market_news SET relation_level = 1 "
            "WHERE analyzed = 1 AND relation_level > 1 "
            "AND (relations_stocks IS NULL OR relations_stocks IN ('', '[]', 'null'))"
        )
    )
    logger.info("新闻关联度封顶：%s 行无标的的高关联度已压到 1", result.rowcount or 0)


def _m168_clean_delisted_and_measure_stocks(conn: Connection) -> None:
    """存量关联标的清洗：退市股不可交易，度量词不是公司。

    实测 600240（清单「退市华业」）被 LLM 挂成「华业资本」；875186（新三板
    「百分点」）因正文「上涨 0.25 个百分点」被当成公司，17 行全属误挂。
    这里用与实时链路相同的 ``merge_stocks`` + ``prune_measure_word_stocks``
    重写历史行；清空后按 167 的口径把已分析行的 relation_level 压到 1，
    未分析行只清标的、不动关联度。
    """
    if not _has_table(conn, "market_news"):
        return
    # 延迟导入：news_store 依赖 database 模块，顶层导入会形成循环。
    from src.modules.market.news_store import merge_stocks
    from src.modules.market.stock_names import prune_measure_word_stocks

    rows = conn.execute(
        text(
            "SELECT id, analyzed, relation_level, relations_stocks, digest, raw_text "
            "FROM market_news WHERE relations_stocks IS NOT NULL "
            "AND relations_stocks <> ''"
        )
    ).all()
    updates: list[dict] = []
    capped = 0
    for news_id, analyzed, relation_level, raw, digest, raw_text in rows:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            continue
        if not isinstance(parsed, list):
            continue
        cleaned = prune_measure_word_stocks(
            merge_stocks(parsed), f"{digest or ''} {raw_text or ''}"
        )
        if cleaned == parsed:
            continue
        level = int(relation_level or 0)
        if not cleaned and int(analyzed or 0) and level > 1:
            level = 1
            capped += 1
        updates.append(
            {
                "id": news_id,
                "stocks": json.dumps(cleaned, ensure_ascii=False),
                "relation_level": level,
            }
        )
    if not updates:
        return
    conn.execute(
        text(
            "UPDATE market_news SET relations_stocks = :stocks, "
            "relation_level = :relation_level WHERE id = :id"
        ),
        updates,
    )
    logger.info(
        "存量关联标的清洗（退市/度量词）：重写 %s 条，其中 %s 条关联度压到 1",
        len(updates),
        capped,
    )


def _m169_align_stock_code_names(conn: Connection) -> None:
    """存量关联标的：把「代码对、公司错」的条目按正文点名纠正过来。

    LLM 会给出存在但属于别家的代码（「中航沈飞」挂 002179，002179 实为中航光电）；
    港美股公司名挂 A 股代码（「吉利汽车」挂 001872 招商港口）同样有害。
    这里用与实时链路相同的 ``merge_stocks`` + ``align_stocks`` 重算历史行，
    清空后按 167 的口径把已分析行的 relation_level 压到 1。
    """
    if not _has_table(conn, "market_news"):
        return
    from src.modules.market.news_store import merge_stocks
    from src.modules.market.stock_names import align_stocks, prune_measure_word_stocks

    rows = conn.execute(
        text(
            "SELECT id, analyzed, relation_level, relations_stocks, digest, raw_text "
            "FROM market_news WHERE relations_stocks IS NOT NULL "
            "AND relations_stocks <> ''"
        )
    ).all()
    updates: list[dict] = []
    capped = 0
    for news_id, analyzed, relation_level, raw, digest, raw_text in rows:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            continue
        if not isinstance(parsed, list):
            continue
        body = f"{digest or ''} {raw_text or ''}"
        cleaned = align_stocks(merge_stocks(parsed))
        cleaned = prune_measure_word_stocks(cleaned, body)
        if cleaned == parsed:
            continue
        level = int(relation_level or 0)
        if not cleaned and int(analyzed or 0) and level > 1:
            level = 1
            capped += 1
        updates.append(
            {
                "id": news_id,
                "stocks": json.dumps(cleaned, ensure_ascii=False),
                "relation_level": level,
            }
        )
    if not updates:
        return
    conn.execute(
        text(
            "UPDATE market_news SET relations_stocks = :stocks, "
            "relation_level = :relation_level WHERE id = :id"
        ),
        updates,
    )
    logger.info(
        "存量关联标的清洗（名称-代码一致性）：重写 %s 条，其中 %s 条关联度压到 1",
        len(updates),
        capped,
    )


def _m170_drop_neeq_stocks(conn: Connection) -> None:
    """存量关联标的：剔除新三板（8xxxxx），北交所旧代码改挂 920xxx。

    东财北交所清单（``m:0+t:81``）实际混入全部新三板，43/83/87 前缀无法区分
    北交所与新三板；新三板不可在沪深北交易所连续竞价，挂进来无法行情联动。
    北交所 2024 年统一改号 920xxx，旧代码在清单里带「(已切换)」标记，可由
    去掉标记后的简称一对一映射到现行代码。这里用与实时链路相同的
    ``merge_stocks``（含旧代码改号）+ ``align_stocks`` + ``prune_measure_word_stocks``
    重算历史行；清空后按 167 的口径把已分析行的 relation_level 压到 1。
    """
    if not _has_table(conn, "market_news"):
        return
    from src.modules.market.news_store import merge_stocks
    from src.modules.market.stock_names import align_stocks, prune_measure_word_stocks

    rows = conn.execute(
        text(
            "SELECT id, analyzed, relation_level, relations_stocks, digest, raw_text "
            "FROM market_news WHERE relations_stocks IS NOT NULL "
            "AND relations_stocks <> ''"
        )
    ).all()
    updates: list[dict] = []
    capped = 0
    for news_id, analyzed, relation_level, raw, digest, raw_text in rows:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            continue
        if not isinstance(parsed, list):
            continue
        body = f"{digest or ''} {raw_text or ''}"
        cleaned = align_stocks(merge_stocks(parsed))
        cleaned = prune_measure_word_stocks(cleaned, body)
        if cleaned == parsed:
            continue
        level = int(relation_level or 0)
        if not cleaned and int(analyzed or 0) and level > 1:
            level = 1
            capped += 1
        updates.append(
            {
                "id": news_id,
                "stocks": json.dumps(cleaned, ensure_ascii=False),
                "relation_level": level,
            }
        )
    if not updates:
        return
    conn.execute(
        text(
            "UPDATE market_news SET relations_stocks = :stocks, "
            "relation_level = :relation_level WHERE id = :id"
        ),
        updates,
    )
    logger.info(
        "存量关联标的清洗（新三板/北交所改号）：重写 %s 条，其中 %s 条关联度压到 1",
        len(updates),
        capped,
    )


def _m171_drop_unlisted_stocks(conn: Connection) -> None:
    """存量关联标的：剔除清单里不存在的代码，并用刷新后的清单补齐官方简称。

    证券清单补齐后（北交所只留 920xxx、新增 LOF 与债券 ETF），历史行里仍有
    LLM 编造的未上市代码（601986/603438）与场外基金代码（000746），它们
    无法行情联动。这里用与实时链路相同的 ``merge_stocks``（含清单成员校验）
    + ``align_stocks`` + ``prune_measure_word_stocks`` 重算；清空后按 167 的
    口径把已分析行的 relation_level 压到 1，清单缺失时不动存量。
    """
    if not _has_table(conn, "market_news"):
        return
    from src.modules.market.news_store import merge_stocks
    from src.modules.market.stock_names import (
        align_stocks,
        catalog_available,
        prune_measure_word_stocks,
    )

    if not catalog_available():
        logger.warning("证券清单不可用，跳过 v171 存量清洗")
        return

    rows = conn.execute(
        text(
            "SELECT id, analyzed, relation_level, relations_stocks, digest, raw_text "
            "FROM market_news WHERE relations_stocks IS NOT NULL "
            "AND relations_stocks <> ''"
        )
    ).all()
    updates: list[dict] = []
    capped = 0
    for news_id, analyzed, relation_level, raw, digest, raw_text in rows:
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (TypeError, ValueError):
            continue
        if not isinstance(parsed, list):
            continue
        body = f"{digest or ''} {raw_text or ''}"
        cleaned = align_stocks(merge_stocks(parsed))
        cleaned = prune_measure_word_stocks(cleaned, body)
        if cleaned == parsed:
            continue
        level = int(relation_level or 0)
        if not cleaned and int(analyzed or 0) and level > 1:
            level = 1
            capped += 1
        updates.append(
            {
                "id": news_id,
                "stocks": json.dumps(cleaned, ensure_ascii=False),
                "relation_level": level,
            }
        )
    if not updates:
        return
    conn.execute(
        text(
            "UPDATE market_news SET relations_stocks = :stocks, "
            "relation_level = :relation_level WHERE id = :id"
        ),
        updates,
    )
    logger.info(
        "存量关联标的清洗（未上市/清单刷新）：重写 %s 条，其中 %s 条关联度压到 1",
        len(updates),
        capped,
    )


def _m172_discard_exhausted_rows(conn: Connection) -> None:
    """把重试额度耗尽、仍未被分析的行移入 discard 表。

    这类行已被 catchup 永久跳过（``analyze_fail_count >= MAX_ANALYZE_FAILS``），
    留在 market_news 里只会占位；其中内容被模型安全策略拒答的还会每轮批量
    调用时把同批其他新闻一起拖成 400。移入 discard 后保留判重键，避免下一轮
    采集把同一条重新入库再撞一次。
    """
    if not _has_table(conn, "market_news") or not _has_table(conn, "market_news_discards"):
        return
    _ensure_market_news_discards_audit_columns(conn)
    discarded = conn.execute(
        text(
            "INSERT INTO market_news_discards "
            "(news_md5, url, title_key, news_time, digest, reason, discarded_at) "
            "SELECT m.news_md5, COALESCE(m.url, ''), COALESCE(m.title_key, ''), "
            "m.news_time, SUBSTR(COALESCE(m.digest, ''), 1, 2000), "
            "'analyze_retry_exhausted', CURRENT_TIMESTAMP "
            "FROM market_news m WHERE m.analyzed = 0 AND m.analyze_fail_count >= 3 "
            "AND NOT EXISTS ("
            "SELECT 1 FROM market_news_discards d WHERE d.news_md5 = m.news_md5)"
        )
    ).rowcount
    removed = conn.execute(
        text(
            "DELETE FROM market_news WHERE analyzed = 0 AND analyze_fail_count >= 3"
        )
    ).rowcount
    logger.info("清理重试耗尽的新闻：移入 discard %s 条，删除 %s 条", discarded, removed)


def _m173_research_audit_indexes(conn: Connection) -> None:
    """为投研编排审计表补齐高频查询与清理索引，消除全表扫描。"""
    index_specs = (
        (
            "research_runs",
            "CREATE INDEX IF NOT EXISTS ix_research_runs_scope_status_asof "
            "ON research_runs(agent_name, scope_hash, status, as_of)",
        ),
        (
            "research_runs",
            "CREATE INDEX IF NOT EXISTS ix_research_runs_created_at "
            "ON research_runs(created_at)",
        ),
        (
            "research_deliveries",
            "CREATE INDEX IF NOT EXISTS ix_research_deliveries_status "
            "ON research_deliveries(status)",
        ),
        (
            "research_notification_outbox",
            "CREATE INDEX IF NOT EXISTS ix_research_outbox_scope_status_updated "
            "ON research_notification_outbox(policy_scope, status, updated_at)",
        ),
    )
    for table, ddl in index_specs:
        if _has_table(conn, table):
            conn.execute(text(ddl))


def _m174_paper_position_entry_reason(conn: Connection) -> None:
    """模拟盘持仓落库买入原因快照，避免信号日更后列表看不到建仓依据。"""
    _add_column_if_missing(
        conn,
        "paper_trading_positions",
        "strategy_name",
        "ALTER TABLE paper_trading_positions ADD COLUMN strategy_name TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "paper_trading_positions",
        "entry_signal",
        "ALTER TABLE paper_trading_positions ADD COLUMN entry_signal TEXT DEFAULT ''",
    )
    _add_column_if_missing(
        conn,
        "paper_trading_positions",
        "entry_reason",
        "ALTER TABLE paper_trading_positions ADD COLUMN entry_reason TEXT DEFAULT ''",
    )
    if not _has_table(conn, "paper_trading_positions"):
        return
    if not _has_table(conn, "strategy_signal_runs"):
        return

    def _compose(reason: str | None, signal: str | None, name: str | None) -> tuple[str, str, str]:
        sig = (signal or "").strip()
        nam = (name or "").strip()
        why = (reason or "").strip() or sig or nam
        return why[:500], sig[:200], nam[:80]

    rows = conn.execute(
        text(
            """
SELECT id, signal_run_id, stock_symbol, stock_market, signal_snapshot_date, strategy_code,
       COALESCE(entry_reason, ''), COALESCE(entry_signal, ''), COALESCE(strategy_name, '')
FROM paper_trading_positions
WHERE COALESCE(entry_reason, '') = ''
   OR COALESCE(entry_signal, '') = ''
   OR COALESCE(strategy_name, '') = ''
"""
        )
    ).fetchall()
    updated = 0
    for row in rows:
        pos_id, run_id, symbol, market, snap, code, old_reason, old_signal, old_name = row
        found = None
        if run_id:
            found = conn.execute(
                text(
                    """
SELECT reason, signal, strategy_name
FROM strategy_signal_runs WHERE id = :id LIMIT 1
"""
                ),
                {"id": int(run_id)},
            ).first()
        if found is None and symbol and snap and code:
            found = conn.execute(
                text(
                    """
SELECT reason, signal, strategy_name
FROM strategy_signal_runs
WHERE stock_symbol = :symbol
  AND stock_market = :market
  AND snapshot_date = :snap
  AND strategy_code = :code
ORDER BY id DESC
LIMIT 1
"""
                ),
                {
                    "symbol": symbol,
                    "market": market or "CN",
                    "snap": snap,
                    "code": code,
                },
            ).first()
        if found is None:
            continue
        why, sig, nam = _compose(found[0], found[1], found[2])
        conn.execute(
            text(
                """
UPDATE paper_trading_positions
SET entry_reason = :reason,
    entry_signal = :signal,
    strategy_name = :name
WHERE id = :id
"""
            ),
            {
                "id": int(pos_id),
                "reason": why or (old_reason or ""),
                "signal": sig or (old_signal or ""),
                "name": nam or (old_name or ""),
            },
        )
        updated += 1
    if updated:
        logger.info("已回填模拟盘持仓买入原因 %s 条", updated)


def _m175_ai_model_capabilities(conn: Connection) -> None:
    """AIModel 加 capabilities JSON 列，让网关可按能力标签自动路由。

    自动按 model id 关键字推断已有模型的 capabilities，避免首次迁移后全部为空，
    导致路由层无候选可选。推断口径与 providers._infer_capabilities 保持一致。
    """
    table = "ai_models"
    if _has_column(conn, table, "capabilities"):
        return
    conn.execute(
        text(
            f"ALTER TABLE {table} ADD COLUMN capabilities TEXT"
        )
    )

    def _infer(model_id: str) -> str:
        lower = (model_id or "").lower()
        caps: list[str] = ["chat"]
        if any(k in lower for k in ("vision", "vl", "multimodal", "omni")):
            caps.append("vision")
        if any(k in lower for k in ("flash", "mini", "fast", "lite", "light", "turbo")):
            caps.append("quick")
        # 深度推理候选: o1/o3/o4、glm-4.5/4.6/5*、deepseek-reasoner、qwen3、gemini-2.5
        deep = (
            lower.startswith(("o1", "o3", "o4"))
            or lower.startswith(("glm-4.5", "glm-4.6", "glm-5"))
            or "deepseek-reasoner" in lower
            or "qwen3" in lower
            or "gemini-2.5" in lower
        )
        if deep:
            caps.append("deep")
        return json.dumps(caps, ensure_ascii=False)

    rows = conn.execute(
        text(f"SELECT id, model FROM {table} WHERE capabilities IS NULL")
    ).fetchall()
    filled = 0
    for mid, model_id in rows:
        conn.execute(
            text(f"UPDATE {table} SET capabilities = :c WHERE id = :id"),
            {"c": _infer(model_id or ""), "id": int(mid)},
        )
        filled += 1
    logger.info("m175: 为 %s 条 AI 模型推断 capabilities", filled)


MIGRATIONS: tuple[Migration, ...] = (
    Migration(101, "agent_config_kind_and_visibility", _m101_agent_config_kind),
    Migration(102, "backfill_agent_kind_data", _m102_backfill_agent_kind),
    Migration(103, "agent_run_observability_fields", _m103_agent_run_observability),
    Migration(104, "analysis_history_kind_snapshot", _m104_history_kind_snapshot),
    Migration(105, "indexes_for_agent_kind_and_history", _m105_indexes),
    Migration(106, "log_entry_observability_fields", _m106_log_observability),
    Migration(107, "stock_suggestion_market_dimension", _m107_suggestion_market_dimension),
    Migration(108, "entry_candidates_table", _m108_entry_candidates_table),
    Migration(109, "entry_candidate_upgrade", _m109_entry_candidate_upgrade),
    Migration(110, "entry_candidate_outcomes", _m110_entry_candidate_outcomes),
    Migration(111, "strategy_layer", _m111_strategy_layer),
    Migration(112, "strategy_analytics_snapshots", _m112_strategy_analytics_snapshots),
    Migration(113, "market_scan_snapshot_and_mixed_source", _m113_market_scan_snapshot_and_mixed_source),
    Migration(114, "paper_trading_tables", _m114_paper_trading_tables),
    Migration(115, "paper_trading_excluded_markets", _m115_paper_trading_excluded_markets),
    Migration(116, "chat_tables", _m116_chat_tables),
    Migration(117, "chat_initial_context", _m117_chat_initial_context),
    Migration(118, "paper_trading_market_allocations", _m118_paper_trading_market_allocations),
    Migration(119, "pat_and_mcp_tables", _m119_pat_and_mcp_tables),
    Migration(120, "agent_prediction_evaluation", _m120_agent_prediction_evaluation),
    Migration(121, "backtest_runs", _m121_backtest_runs),
    Migration(122, "assistant_task_snapshots", _m122_assistant_task_snapshots),
    Migration(123, "assistant_approval_workflow", _m123_assistant_approval_workflow),
    Migration(124, "assistant_context_snapshots", _m124_assistant_context_snapshots),
    Migration(125, "assistant_task_protocol", _m125_assistant_task_protocol),
    Migration(126, "assistant_task_events", _m126_assistant_task_events),
    Migration(127, "assistant_trace_metrics", _m127_assistant_trace_metrics),
    Migration(128, "assistant_trusted_results", _m128_assistant_trusted_results),
    Migration(129, "assistant_task_notifications", _m129_assistant_task_notifications),
    Migration(130, "global_notifications", _m130_global_notifications),
    Migration(131, "assistant_conversation_titles", _m131_assistant_conversation_titles),
    Migration(132, 'assistant_context_exports', _m132_assistant_context_exports),
    Migration(133, "archive_idle_intraday_notifications", _m133_archive_idle_intraday_notifications),
    Migration(134, "remove_manual_feedback", _m134_remove_manual_feedback),
    Migration(135, "retire_unused_agents", _m135_retire_unused_agents),
    Migration(136, "paper_trading_settlement", _m136_paper_trading_settlement),
    Migration(137, "stock_asset_type", _m137_stock_asset_type),
    Migration(138, "investment_research_delivery", _m138_investment_research),
    Migration(139, "retire_session_legacy", _m139_retire_session_legacy),
    Migration(140, "market_news_and_digest", _m140_market_news_and_digest),
    Migration(141, "llm_token_usage", _m141_llm_token_usage),
    Migration(142, "json_store_chinese", _m142_json_store_chinese),
    Migration(143, "scheduler_job_runs", _m143_scheduler_job_runs),
    Migration(144, "scheduler_job_configs", _m144_scheduler_job_configs),
    Migration(145, "schema_table_comments", _m145_schema_table_comments),
    Migration(146, "drop_news_cache", _m146_drop_news_cache),
    Migration(147, "market_news_reasons", _m147_market_news_reasons),
    Migration(148, "news_retry_and_digest_hash", _m148_news_retry_and_digest_hash),
    Migration(149, "market_news_raw_text", _m149_market_news_raw_text),
    Migration(150, "relabel_ths_reports", _m150_relabel_ths_reports),
    Migration(151, "discard_neutral_news", _m151_discard_neutral_news),
    Migration(152, "discard_weak_signal_news", _m152_discard_weak_signal_news),
    Migration(153, "news_title_dedupe", _m153_news_title_dedupe),
    Migration(154, "news_similar_title_dedupe", _m154_news_similar_title_dedupe),
    Migration(155, "market_news_pending_index", _m155_market_news_pending_index),
    Migration(156, "point_in_time_frozen", _m156_point_in_time_frozen),
    Migration(157, "signal_actionable_flag", _m157_signal_actionable),
    Migration(158, "news_title_key_extend", _m158_news_title_key_extend),
    Migration(159, "strategy_benchmark", _m159_strategy_benchmark),
    Migration(160, "factor_calibration_honesty", _m160_factor_calibration_honesty),
    Migration(161, "refresh_table_comments", _m161_refresh_table_comments),
    Migration(162, "drop_wallstreet_event_news", _m162_drop_wallstreet_event_news),
    Migration(164, "normalize_datasource_priority", _m164_normalize_datasource_priority),
    Migration(165, "clean_news_relation_codes", _m165_clean_news_relation_codes),
    Migration(166, "merge_duplicate_news", _m166_merge_duplicate_news),
    Migration(167, "cap_relation_without_stock", _m167_cap_relation_without_stock),
    Migration(168, "clean_delisted_and_measure_stocks", _m168_clean_delisted_and_measure_stocks),
    Migration(169, "align_stock_code_names", _m169_align_stock_code_names),
    Migration(170, "drop_neeq_stocks", _m170_drop_neeq_stocks),
    Migration(171, "drop_unlisted_stocks", _m171_drop_unlisted_stocks),
    Migration(172, "discard_exhausted_rows", _m172_discard_exhausted_rows),
    Migration(173, "research_audit_indexes", _m173_research_audit_indexes),
    Migration(174, "paper_position_entry_reason", _m174_paper_position_entry_reason),
    Migration(175, "ai_model_capabilities", _m175_ai_model_capabilities),
)


def _get_applied(conn: Connection, version: int) -> tuple[int, str, int] | None:
    row = conn.execute(
        text(
            """
SELECT version, checksum, success
FROM schema_migrations
WHERE version = :version
LIMIT 1
"""
        ),
        {"version": version},
    ).first()
    if not row:
        return None
    return int(row[0]), str(row[1]), int(row[2])


def has_pending_migrations(engine: Engine) -> bool:
    with engine.connect() as conn:
        # Detection must be read-only so backup precedes all schema writes.
        if not conn.execute(text("SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_migrations'")).first():
            return True
        for m in MIGRATIONS:
            rec = _get_applied(conn, m.version)
            # 已成功的迁移只要 version 在就不算待执行：checksum 取自 runner 源码，
            # 格式化/注释改动也会变，不能据此重跑（也不能因此每次启动都全库备份）。
            if not rec or rec[2] != 1:
                return True
    return False


def run_versioned_migrations(engine: Engine) -> None:
    with engine.begin() as conn:
        _ensure_schema_table(conn)

    for m in MIGRATIONS:
        with engine.begin() as conn:
            _ensure_schema_table(conn)
            rec = _get_applied(conn, m.version)
            if rec and rec[2] == 1:
                if rec[1] != m.checksum:
                    # 已发布迁移不可改；改动只告警并更新记录，需要新逻辑请加新 version。
                    logger.warning(
                        "Migration v%s (%s) 源码在应用后被修改，跳过重跑；如需生效请新增迁移版本",
                        m.version,
                        m.name,
                    )
                    conn.execute(
                        text("UPDATE schema_migrations SET checksum = :checksum WHERE version = :version"),
                        {"checksum": m.checksum, "version": m.version},
                    )
                continue

            conn.execute(
                text(
                    """
INSERT INTO schema_migrations(version, name, checksum, success, error)
VALUES(:version, :name, :checksum, 0, '')
ON CONFLICT(version) DO UPDATE SET
  name = excluded.name,
  checksum = excluded.checksum,
  success = 0,
  error = ''
"""
                ),
                {
                    "version": m.version,
                    "name": m.name,
                    "checksum": m.checksum,
                },
            )
            logger.info("Applying migration v%s: %s", m.version, m.name)

            try:
                m.runner(conn)
                conn.execute(
                    text(
                        """
UPDATE schema_migrations
SET success = 1,
    error = '',
    applied_at = CURRENT_TIMESTAMP
WHERE version = :version
"""
                    ),
                    {"version": m.version},
                )
            except Exception as exc:
                conn.execute(
                    text(
                        """
UPDATE schema_migrations
SET success = 0,
    error = :error,
    applied_at = CURRENT_TIMESTAMP
WHERE version = :version
"""
                    ),
                    {"version": m.version, "error": str(exc)[:2000]},
                )
                logger.exception("Migration v%s failed: %s", m.version, m.name)
                raise
