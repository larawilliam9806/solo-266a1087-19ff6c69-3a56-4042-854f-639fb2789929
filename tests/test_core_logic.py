"""纯逻辑单元测试：流号、32KiB 约束、GOAWAY 分类、预算装箱、故障武装参数。"""

from __future__ import annotations

import pytest

from relay_pkg.core import (
    build_arm_payload,
    classify_unconfirmed,
    client_stream_id,
    pack_by_budget,
    validate_initial_batch,
)
from relay_pkg.models import ItemIn, ScenarioSpec


def test_client_stream_ids_are_odd_and_ordered():
    assert [client_stream_id(i) for i in range(5)] == [1, 3, 5, 7, 9]


def test_batch_size_limit_boundary():
    items = [ItemIn(item_id="a", body="x" * 32768)]
    assert validate_initial_batch(items) == 32768
    with pytest.raises(ValueError, match="32 KiB"):
        validate_initial_batch([ItemIn(item_id="a", body="x" * 32769)])
    with pytest.raises(ValueError, match="唯一"):
        validate_initial_batch(
            [ItemIn(item_id="a", body=""), ItemIn(item_id="a", body="")]
        )


def test_classify_goaway_matrix():
    # 无 GOAWAY：全部待核对
    assert classify_unconfirmed(1, None) == (False, "no_goaway_received")
    assert classify_unconfirmed(9, None)[0] is False
    # 有 GOAWAY L=5：<=5 待核对（含边界相等），>5 可补送
    assert classify_unconfirmed(1, 5) == (
        False,
        "unconfirmed_stream_at_or_below_goaway_last",
    )
    assert classify_unconfirmed(5, 5)[0] is False
    assert classify_unconfirmed(7, 5) == (
        True,
        "stream_above_goaway_last_stream_id",
    )
    assert classify_unconfirmed(9, 5)[0] is True


def test_pack_budget_demo_split():
    # 候选正文 [900, 1800]，预算 1200：只装下 900
    r = pack_by_budget([900, 1800], 1200)
    assert r.selected_indexes == [0]
    assert r.deferred_indexes == [1]
    assert r.used_bytes == 900
    assert r.remaining_bytes == 300


def test_pack_budget_all_fit():
    r = pack_by_budget([900, 1800], 4096)
    assert r.selected_indexes == [0, 1]
    assert r.deferred_indexes == []
    assert r.used_bytes == 2700
    assert r.remaining_bytes == 1396


def test_pack_budget_zero_defers_all():
    r = pack_by_budget([10, 20], 0)
    assert r.selected_indexes == []
    assert r.deferred_indexes == [0, 1]
    assert r.used_bytes == 0 and r.remaining_bytes == 0


def test_pack_skips_non_fitting_and_tries_later_smaller():
    # 顺序贪心但不阻塞：2000 装不下 1000 预算，后面 500 仍装下
    r = pack_by_budget([2000, 500], 1000)
    assert r.selected_indexes == [1]
    assert r.deferred_indexes == [0]
    assert r.used_bytes == 500
    assert r.remaining_bytes == 500


def test_pack_exact_fit():
    r = pack_by_budget([1000], 1000)
    assert r.selected_indexes == [0]
    assert r.remaining_bytes == 0


def test_pack_check_remaining_trace():
    r = pack_by_budget([900, 1800], 1200)
    assert r.check_remaining == [1200, 300]


def test_pack_strict_prefix_blocks_later_small_items():
    # strict：第一项 2000 装不下 1000 预算，后面的 500 也不再尝试
    r = pack_by_budget([2000, 500], 1000, policy="strict_prefix")
    assert r.selected_indexes == []
    assert r.deferred_indexes == [0, 1]
    assert r.used_bytes == 0
    assert r.check_remaining == [1000, 1000]


def test_pack_strict_prefix_fits_prefix():
    r = pack_by_budget([600, 400, 500], 1000, policy="strict_prefix")
    # 600 装下(剩400)，400 恰好装下(剩0)，500 装不下且其后无项
    assert r.selected_indexes == [0, 1]
    assert r.deferred_indexes == [2]
    assert r.used_bytes == 1000
    assert r.remaining_bytes == 0


def test_pack_unknown_policy_rejected():
    with pytest.raises(ValueError):
        pack_by_budget([1], 10, policy="nope")


def test_arm_payload_hold_goaway_explicit_index():
    p = build_arm_payload(
        ScenarioSpec(mode="hold_goaway", goaway_last_index=2), n_items=5
    )
    assert p == {"mode": "hold_goaway", "goaway_last_stream_id": 5}


def test_arm_payload_hold_goaway_default_mid():
    p = build_arm_payload(ScenarioSpec(mode="hold_goaway"), n_items=5)
    assert p["goaway_last_stream_id"] == 3  # 5//2-1 = 1 -> 流 3


def test_arm_payload_disconnect():
    p = build_arm_payload(
        ScenarioSpec(mode="disconnect", drop_after_index=1), n_items=5
    )
    assert p == {"mode": "disconnect", "drop_after_stream_id": 3}
    p2 = build_arm_payload(ScenarioSpec(mode="disconnect"), n_items=3)
    assert p2["drop_after_stream_id"] == 3  # 默认 min(1, n-1)=1 -> 流 3


def test_arm_payload_normal():
    assert build_arm_payload(ScenarioSpec(mode="normal"), n_items=5) == {"mode": "normal"}


def test_arm_payload_index_out_of_range():
    with pytest.raises(ValueError):
        build_arm_payload(
            ScenarioSpec(mode="hold_goaway", goaway_last_index=9), n_items=5
        )
