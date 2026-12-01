"""Agent 运行互斥：同一 Agent 的定时任务与手动触发不重叠执行。

定时任务跑在主事件循环，手动异步触发跑在独立线程的事件循环，调度器重载后旧任务也可能
仍在跑——APScheduler 的 max_instances 只管同一个 scheduler 内的同一 job，覆盖不到这些情况，
所以用进程级登记表兜底。

键约定：``FULL_RUN`` 表示覆盖该 Agent 全部关联股票的运行（手动批量触发、无个股绑定的调度），
其余键为个股绑定计划（stock_agent_id）。全量运行与任何同 Agent 运行互斥；不同个股计划可并行。
"""

from __future__ import annotations

import threading
from collections.abc import Iterator
from contextlib import contextmanager

FULL_RUN = "*"

_lock = threading.Lock()
_running: dict[str, set[str]] = {}


def _try_begin(agent_name: str, run_key: str) -> bool:
    with _lock:
        keys = _running.setdefault(agent_name, set())
        if FULL_RUN in keys or run_key in keys:
            return False
        if run_key == FULL_RUN and keys:
            return False
        keys.add(run_key)
        return True


def _end(agent_name: str, run_key: str) -> None:
    with _lock:
        keys = _running.get(agent_name)
        if not keys:
            return
        keys.discard(run_key)
        if not keys:
            _running.pop(agent_name, None)


@contextmanager
def exclusive_agent_run(agent_name: str, run_key: str = FULL_RUN) -> Iterator[bool]:
    """抢占运行权；产出 False 表示已有冲突运行，调用方应跳过本次执行。"""
    acquired = _try_begin(agent_name, run_key)
    try:
        yield acquired
    finally:
        if acquired:
            _end(agent_name, run_key)
