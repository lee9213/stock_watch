"""从环境变量读取运行期设置，定义应用运行所需的配置结构。

该模块可同时被 HTTP、后台任务和平台适配器使用；它不包含任何投资或产品决策。
"""

from dataclasses import dataclass, field
from pydantic import AliasChoices, Field, model_validator
from pydantic_settings import BaseSettings

from src.platform.marketdata.models import MarketCode
from src.platform.marketdata.instruments import infer_asset_type


class Settings(BaseSettings):
    """环境变量配置"""

    # AI
    ai_base_url: str = "https://open.bigmodel.cn/api/paas/v4"
    ai_api_key: str = ""
    ai_model: str = "glm-4"

    # Assistant context engineering. The compression model is optional: when
    # unset, the host reuses the configured default assistant model.
    context_compression_model_id: int | None = Field(default=None, ge=1)
    context_compression_temperature: float = Field(default=0.1, ge=0.0, le=2.0)
    context_summary_max_tokens: int = Field(default=800, ge=128, le=4_000)
    context_max_tokens: int = Field(default=12_000, ge=256)
    context_soft_limit_tokens: int = Field(default=8_400, ge=128)
    context_hard_limit_tokens: int = Field(default=10_200, ge=256)
    context_keep_recent_messages: int = Field(default=8, ge=1, le=100)
    tool_research_enabled: bool = True

    # Telegram
    notify_telegram_bot_token: str = ""
    notify_telegram_chat_id: str = ""

    # 代理
    http_proxy: str = ""

    # 通知策略（可通过 UI 的“系统设置”覆盖）
    # 静默时间段（本地时区），格式: HH:MM-HH:MM，空为关闭；跨夜示例: 23:00-07:00
    notify_quiet_hours: str = ""
    # 通知失败重试次数（不含首次尝试）
    notify_retry_attempts: int = 2
    # 重试退避秒数（基数），实际会按 1x,2x,... 递增
    notify_retry_backoff_seconds: float = 2.0
    # 幂等窗口覆盖（JSON），示例: {"daily_report":720}
    notify_dedupe_ttl_overrides: str = ""

    # SSL 证书（企业环境）
    ca_cert_file: str = ""

    # TuShare（盘前简报 index_daily / daily / news）
    tushare_token: str = Field(
        default="",
        validation_alias=AliasChoices("TUSHARE_TOKEN", "tushare_token"),
    )

    # 默认自选股（逗号分隔，支持「代码:名称」、纯代码或纯名称）
    # 启动时幂等补齐到 stocks 表，不重复插入、不删除已有自选股
    default_watchlist: str = Field(
        default="",
        validation_alias=AliasChoices("DEFAULT_WATCHLIST", "WATCHLIST_STOCKS"),
    )
    # 默认自选股自动绑定的 Agent 列表（逗号分隔，如 premarket_outlook,intraday_monitor,daily_report）
    # 留空则不自动绑定；仅对配置中列出的自选股做幂等补齐，不覆盖已有绑定配置
    default_watchlist_agents: str = Field(
        default="",
        validation_alias=AliasChoices("DEFAULT_WATCHLIST_AGENTS", "WATCHLIST_AGENTS"),
    )

    # 调度
    # day_of_week 使用 POSIX cron 语义(1-5=周一到周五)
    daily_report_cron: str = "30 15 * * 1-5"

    # 部署执行时区（任务调度、通知静默时段；浏览器显示使用用户本地时区）。
    # 统一使用一个环境变量控制：TZ（默认 Asia/Shanghai）。
    # 建议使用 IANA 时区名，如 Asia/Shanghai, America/New_York。
    app_timezone: str = Field(
        default="Asia/Shanghai",
        validation_alias=AliasChoices("TZ", "APP_TIMEZONE"),
    )

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        # .env 里可能有 HTTPS_PROXY 等未声明字段(httpx/系统标准变量),忽略不报错
        "extra": "ignore",
    }

    @model_validator(mode="after")
    def validate_context_thresholds(self) -> "Settings":
        if not self.context_soft_limit_tokens < self.context_hard_limit_tokens <= self.context_max_tokens:
            raise ValueError(
                "context thresholds must satisfy soft_limit < hard_limit <= max_tokens"
            )
        return self


@dataclass
class StockConfig:
    """自选股配置"""

    symbol: str
    name: str
    market: MarketCode
    asset_type: str | None = None

    def __post_init__(self):
        self.asset_type = infer_asset_type(self.name, self.asset_type)


@dataclass
class AppConfig:
    """应用完整配置"""

    settings: Settings
    watchlist: list[StockConfig] = field(default_factory=list)
