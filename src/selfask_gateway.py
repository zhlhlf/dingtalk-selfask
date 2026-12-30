#!/usr/bin/env python3
"""钉钉会话层门面：按配置选运行时适配器，并转发统一接口。

历史上这里直接调用 OpenClaw gateway；现在具体实现位于
``selfask_runtime_openclaw``，由 ``selfask_runtime`` 根据 ``SELFASK_RUNTIME``
选择。上层（``selfask_app`` / ``selfask_threads``）的导入与函数签名保持不变，
以后换 Hermes 只加适配器模块，不改上层。
"""
from selfask_runtime import (
    RuntimeAdapterError,
    available_runtimes,
    get_runtime,
    reset_runtime_cache,
    resolve_runtime_name,
)


def runtime_name(name=None):
    """当前（或指定）选择的规范化运行时名。"""
    return resolve_runtime_name(name)


# 运行时适配器必须提供的统一接口；门面按名字转发，调用点无需知道实现。
INTERFACE = (
    "gw_call",
    "gw_health",
    "refresh_egress_env",
    "session_state",
    "session_send",
    "stop_run",
    "session_abort",
    "session_reset",
    "session_restore",
    "session_recreate",
    "session_create",
    "session_new",
    "fork_at_message",
    "rewind_at_message",
    "session_fork",
    "history_count",
    "session_rows",
    "resolve_skey",
    "question_pending",
    "question_resolve",
    "history_raw",
    "history_all",
    "await_reply",
    "_msg_text",
    "add_event_listener",
    "subscribe_session",
)


def _delegate(name):
    def call(*args, **kwargs):
        return getattr(get_runtime(), name)(*args, **kwargs)
    call.__name__ = name
    call.__qualname__ = name
    return call


for _name in INTERFACE:
    globals()[_name] = _delegate(_name)

__all__ = list(INTERFACE) + [
    "INTERFACE", "runtime_name", "get_runtime", "resolve_runtime_name",
    "available_runtimes", "RuntimeAdapterError", "reset_runtime_cache",
]
