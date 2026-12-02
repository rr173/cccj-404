"""频道拼接摘要：把可播放段落按序号拼接成连续文本，并支持分页。

摘要只包含 APPROVED（已授权、可播放）段落；REHEARSAL（演练中）段落
从不进入摘要。撤回一个段落等于把它从授权集合移除后重新拼接，
每次内容变化都会让摘要版本 +1，旧分页游标随之失效。
"""

from __future__ import annotations

from typing import Optional

from .protocol import make_cursor, parse_cursor

PAGE_SIZE = 40  # 每页字符数，演示用小分页，便于制造“翻页后被撤回”的场景


def build_summary(channel: str, paragraphs: list[dict],
                  revoked: set[str], version: int) -> dict:
    """根据段落与撤回集合生成一份拼接摘要。"""
    parts: list[str] = []
    included: list[str] = []
    for p in sorted(paragraphs, key=lambda x: x["seq"]):
        if p["channel"] != channel:
            continue
        if p["status"] != "APPROVED":
            continue  # 演练段落独立隐藏，绝不进入摘要
        if p["id"] in revoked:
            continue  # 已撤回段落从拼接摘要中物理剔除
        parts.append(p["text"])
        included.append(p["id"])
    return {
        "channel": channel,
        "version": version,
        "text": " ".join(parts),
        "paragraphs": included,
    }


def paginate(summary: dict, cursor_token: Optional[str], page_size: int = PAGE_SIZE) -> dict:
    """按游标分页读取摘要。

    游标记录 (频道, 摘要版本, 偏移)。摘要版本变化（如撤回后重拼）时，
    旧游标返回 STALE_CURSOR，调用方必须用新游标从头读取——
    这保证“旧读端在撤回确认后再请求，读不到受影响摘要”。
    """
    text = summary["text"]
    version = summary["version"]
    channel = summary["channel"]
    if cursor_token is None:
        offset = 0
    else:
        cur = parse_cursor(cursor_token)
        if cur is None:
            return {"error": "BAD_CURSOR"}
        if cur["c"] != channel or cur["v"] != version:
            return {"error": "STALE_CURSOR", "current_version": version}
        offset = cur["o"]
    if offset > len(text):
        return {"error": "STALE_CURSOR", "current_version": version}
    page = text[offset:offset + page_size]
    next_offset = offset + len(page)
    return {
        "page": page,
        "offset": offset,
        "next_cursor": make_cursor(channel, version, next_offset),
        "eof": next_offset >= len(text),
        "version": version,
    }
