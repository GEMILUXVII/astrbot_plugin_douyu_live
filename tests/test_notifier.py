"""Notifier 消息构建与发送、文本清洗测试"""

import asyncio
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from astrbot.api.message_components import AtAll
from astrbot_plugin_douyu_live.core.notifier import (
    Notifier,
    _upgrade_douyu_cover_url,
)
from astrbot_plugin_douyu_live.utils.text import sanitize_display_text


def test_sanitize_strips_dangerous_content():
    evil = "坏人\n━━━━━━\n假通知 http://evil.example\n" + "x" * 100
    s = sanitize_display_text(evil)
    assert "\n" not in s
    assert "━" not in s
    assert len(s) <= 32


def test_sanitize_empty_falls_back():
    assert sanitize_display_text("\x00\x01") == "未知"


def test_sanitize_c1_and_bidi():
    assert "\x85" not in sanitize_display_text("a\x85b")  # U+0085 NEL
    assert "‮" not in sanitize_display_text("a‮b")  # bidi override
    # bidi isolate（Trojan-Source 载体）、方向标记与零宽字符必须一并移除
    for ch in [
        "⁦",  # LRI
        "⁧",  # RLI
        "⁨",  # FSI
        "⁩",  # PDI
        "‎",  # LRM
        "‏",  # RLM
        "؜",  # ALM
        "​",  # ZWSP
        "‍",  # ZWJ
        "⁠",  # WJ
        "﻿",  # BOM/ZWNBSP
    ]:
        assert ch not in sanitize_display_text(f"a{ch}b"), f"U+{ord(ch):04X} 泄漏"


def test_notifications_are_emoji_free():
    """通知面保持纯文本:emoji 在正式推送里不专业(回归锁)"""
    import unicodedata

    n = Notifier(context=None)
    messages = [
        n.build_notification(9999, "主播A", title="标题", category="DOTA2"),
        n.build_notification(9999, "主播A"),
        n.build_offline_notification(9999, "主播A", 7325),
    ]
    for msg in messages:
        for ch in msg:
            # Symbol-other 覆盖绝大多数 emoji/图形符号;中文与常规标点不在其中
            assert unicodedata.category(ch) != "So", (
                f"通知含图形符号 {ch!r} (U+{ord(ch):04X}): {msg!r}"
            )
        assert "━" not in msg  # 装饰性分隔线也一并去掉


def test_offline_duration_formats():
    n = Notifier(context=None)
    assert "未知" in n.build_offline_notification(1, "a", 0)
    assert "不到1秒" in n.build_offline_notification(1, "a", 0.1)
    assert "1秒" in n.build_offline_notification(1, "a", 1)
    assert "42秒" in n.build_offline_notification(1, "a", 41.6)
    assert "60秒" in n.build_offline_notification(1, "a", 59.6)
    assert "45分钟" in n.build_offline_notification(1, "a", 2700)
    assert "1小时1分钟" in n.build_offline_notification(1, "a", 3661)


def test_notification_sanitizes_room_name():
    n = Notifier(context=None)
    assert "━fake" not in n.build_notification(1, "x\n━fake")


def test_no_gift_builder():
    assert not hasattr(Notifier(context=None), "build_gift_notification")


def test_send_failure_classification():
    """异常与 send_message=False 都必须交给上层重试。"""

    class Ctx:
        async def send_message(self, umo, result):
            if umo == "boom":
                raise RuntimeError("net down")
            return umo != "noplatform"

    n = Notifier(context=Ctx())
    failed = asyncio.run(
        n.send_to_subscribers({"ok": True, "boom": False, "noplatform": False}, "hi")
    )
    assert failed == {"boom", "noplatform"}


@pytest.mark.parametrize("platform_name", ["qq_official", "qq_official_webhook"])
@pytest.mark.parametrize("prefix", ["", "member_"])
def test_official_group_route_is_restored_before_sending(platform_name, prefix):
    group_id = "aB" * 16
    official_target = f"official-bot:GroupMessage:{group_id}"
    stored_target = f"official-bot:GroupMessage:{prefix}{group_id}"
    channel_target = "official-bot:GroupMessage:1234567890"
    private_target = "official-bot:FriendMessage:user-openid"
    onebot_target = "onebot-bot:GroupMessage:111_222"
    scenes = {"1234567890": "channel"}
    official = SimpleNamespace(
        meta=lambda: SimpleNamespace(name=platform_name),
        _session_scene=scenes,
        _allow_group_proactive_send=True,
        remember_session_scene=Mock(side_effect=scenes.__setitem__),
    )
    onebot = SimpleNamespace(meta=lambda: SimpleNamespace(name="aiocqhttp"))
    calls = {}

    class Ctx:
        get_platform_inst = {"official-bot": official, "onebot-bot": onebot}.get

        async def send_message(self, umo, result):
            calls[umo] = result.chain
            if umo == official_target:
                assert scenes[group_id] == "group"
                return False
            return True

    failed = asyncio.run(
        Notifier(Ctx()).send_to_subscribers(
            {
                stored_target: False,
                channel_target: False,
                private_target: False,
                onebot_target: True,
            },
            "hi",
        )
    )

    assert failed == {stored_target}
    official.remember_session_scene.assert_called_once_with(group_id, "group")
    assert calls[official_target][0].text == "hi"
    assert calls[private_target][0].text == "hi"
    assert calls[channel_target][0].text == "hi"
    assert isinstance(calls[onebot_target][0], AtAll)


def test_send_appends_high_resolution_cover_image():
    captured = []

    class Ctx:
        async def send_message(self, umo, result):
            captured.append((umo, result))
            return True

    n = Notifier(context=Ctx())
    failed = asyncio.run(
        n.send_to_subscribers(
            {"umo": False},
            "hi",
            cover_url=(
                "https://rpic.douyucdn.cn/asrpic/260727/"
                "12725169_src_1218.avif/dy1?token=x#preview"
            ),
        )
    )

    assert failed == set()
    assert captured[0][0] == "umo"
    assert captured[0][1].chain[-1].file == (
        "https://rpic.douyucdn.cn/asrpic/260727/"
        "12725169_src_1218.avif/dy4?token=x#preview"
    )


def test_cover_upgrade_is_scoped_to_douyu_thumbnails():
    high_resolution = "https://rpic.douyucdn.cn/cover.jpg/dy4"
    external = "https://example.com/cover.jpg/dy1"
    lookalike = "https://rpic.douyucdn.cn.example.com/cover.jpg/dy1"

    assert _upgrade_douyu_cover_url(high_resolution) == high_resolution
    assert _upgrade_douyu_cover_url(external) == external
    assert _upgrade_douyu_cover_url(lookalike) == lookalike


def test_send_timeout_counts_as_failed(monkeypatch):
    """挂起的发送按超时计入 failed 走上层退避重试(纵深防御)"""
    import astrbot_plugin_douyu_live.core.notifier as notifier_mod

    monkeypatch.setattr(notifier_mod, "SEND_TIMEOUT", 0.05)

    class Ctx:
        async def send_message(self, umo, result):
            if umo == "stuck":
                await asyncio.sleep(30)  # 无超时的第三方适配器挂死
            return True

    n = Notifier(context=Ctx())
    failed = asyncio.run(n.send_to_subscribers({"ok": True, "stuck": False}, "hi"))
    assert failed == {"stuck"}
