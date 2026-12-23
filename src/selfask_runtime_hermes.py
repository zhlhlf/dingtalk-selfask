#!/usr/bin/env python3
"""Hermes 运行时适配器（预留）。

接口与 ``selfask_runtime_openclaw.OpenClawRuntime`` 对齐；对接 Hermes 时把
RPC 调用、会话读写、历史/分叉/问题接口逐个实现，保持 ``selfask_gateway``
的对外函数签名不变。当前尚未接入，初始化即明确失败，避免跑到一半才报错。
"""
from selfask_runtime import RuntimeAdapterError


_MISSING = "Hermes 运行时适配器尚未实现（预留）；请先把 SELFASK_RUNTIME 设为 openclaw"


class HermesRuntime:
    name = "hermes"

    def __init__(self):
        raise RuntimeAdapterError(_MISSING)
