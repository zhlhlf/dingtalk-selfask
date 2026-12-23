#!/usr/bin/env python3
"""运行时适配器选择：默认 OpenClaw，可切换 Hermes（预留）。

钉钉层只认 ``selfask_gateway`` 里的统一接口；真正的 agent runtime 由这里
按 ``SELFASK_RUNTIME``（默认 ``openclaw``）选择并初始化适配器。加一个新运行时
只需在 ``ADAPTERS`` 登记模块与类，不改钉钉、线程编排和状态层。
"""
import importlib

from selfask_config import RUNTIME
from selfask_util import log


class RuntimeAdapterError(RuntimeError):
    """运行时名认不出，或选中的适配器尚未实现。"""


# key 是规范化后的运行时名；别名只用于用户输入（环境变量/命令行）。
ADAPTERS = {
    "openclaw": {
        "module": "selfask_runtime_openclaw",
        "class": "OpenClawRuntime",
        "aliases": ("open-claw", "oc"),
    },
    "hermes": {
        "module": "selfask_runtime_hermes",
        "class": "HermesRuntime",
        "aliases": (),
    },
}

_ALIASES = {alias: name for name, spec in ADAPTERS.items()
            for alias in spec.get("aliases", ())}
_instances = {}


def available_runtimes():
    """已登记的运行时名（不含别名），用于错误提示与测试。"""
    return tuple(ADAPTERS)


def resolve_runtime_name(name=None):
    """把用户选择规范化成登记名；空值回落默认 openclaw。"""
    raw = (name if name is not None else RUNTIME or "openclaw")
    raw = raw.strip().lower()
    if not raw:
        raw = "openclaw"
    resolved = _ALIASES.get(raw, raw)
    if resolved not in ADAPTERS:
        raise RuntimeAdapterError(
            "未知运行时 %r；可选：%s" % (name if name is not None else raw,
                                     ", ".join(available_runtimes())))
    return resolved


def get_runtime(name=None):
    """按选择初始化（每个进程缓存一份）并返回运行时适配器。"""
    key = resolve_runtime_name(name)
    if key in _instances:
        return _instances[key]
    spec = ADAPTERS[key]
    module = importlib.import_module(spec["module"])
    try:
        adapter_cls = getattr(module, spec["class"])
    except AttributeError as e:
        raise RuntimeAdapterError(
            "运行时 %r 的适配器类 %s 不存在：%s" % (key, spec["class"], e))
    adapter = adapter_cls()
    _instances[key] = adapter
    log("runtime: initialized adapter=%s" % key)
    return adapter


def reset_runtime_cache():
    """测试用：丢掉已初始化的适配器，下一次 get_runtime 重新选择。"""
    _instances.clear()
