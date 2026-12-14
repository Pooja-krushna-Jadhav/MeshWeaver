
"""Unit tests for MetricsCollector and TerminalDashboard."""

import asyncio
import math
import sys

import pytest

from meshweaver.core.config import NodeConfig
from meshweaver.core.events import (
    EventBus,
    EVENT_TASK_COMPLETED,
    EVENT_TASK_CREATED,
    EVENT_TASK_FAILED,
    EVENT_NETWORK_FRAME_SENT,
    EVENT_NETWORK_FRAME_RECEIVED,
)
from meshweaver.core.node import Node
from meshweaver.monitoring.dashboard import TerminalDashboard
from meshweaver.monitoring.metrics import MetricsCollector


@pytest.mark.asyncio
async def test_metrics_collector():
    cfg = NodeConfig(name="metric-node")
    cfg.network.tcp_port = 0
    cfg.network.udp_port = 0
    node = Node(cfg)
    collector = MetricsCollector(node.events)

    try:
        await node.events.emit(EVENT_TASK_CREATED, {"name": "test.task"})
        await node.events.emit(EVENT_TASK_COMPLETED, {"task_id": "abc-123"})
        await node.events.emit(
            EVENT_TASK_FAILED,
            {"task_id": "def-456", "error": "test err"},
        )

        collector.record_duration(0.25)
        collector.record_duration(0.35)

        snap = collector.snapshot()
        assert snap.total_tasks_submitted == 1
        assert snap.total_tasks_completed == 1
        assert snap.total_tasks_failed == 1
        assert snap.avg_task_duration_sec == 0.3
        assert len(snap.recent_events) >= 3

    finally:
        collector.stop()
        await node.stop()


@pytest.mark.asyncio
async def test_terminal_dashboard_render_layout():
    cfg = NodeConfig(name="dash-node")
    cfg.network.tcp_port = 0
    cfg.network.udp_port = 0
    node = Node(cfg)
    dashboard = TerminalDashboard(node)

    try:
        layout = dashboard.render_layout()

        assert layout is not None
        assert layout["header"] is not None
        assert layout["body"] is not None
        assert layout["footer"] is not None

    finally:
        dashboard.metrics_collector.stop()
        await node.stop()


@pytest.mark.asyncio
async def test_extended_metrics_snapshot():
    events = EventBus()
    collector = MetricsCollector(events)

    try:
        await events.emit(EVENT_TASK_COMPLETED, {"task_id": "task-1"})
        await events.emit(EVENT_TASK_FAILED, {"task_id": "task-2"})

        collector.record_duration(0.2)
        collector.record_duration(0.4)

        collector.record_frame_sent(3)
        collector.record_frame_received(5)

        await asyncio.sleep(0.01)

        snap = collector.snapshot()
        assert snap.total_tasks_completed == 1
        assert snap.total_tasks_failed == 1
        assert snap.avg_task_duration_sec == 0.3
        assert snap.min_task_duration_sec == 0.2
        assert snap.max_task_duration_sec == 0.4
        assert snap.success_rate == 50.0
        assert snap.failure_rate == 50.0
        assert snap.total_frames_sent == 3
        assert snap.total_frames_received == 5
        assert snap.throughput_tasks_per_sec > 0

    finally:
        collector.stop()


@pytest.mark.asyncio
async def test_network_frame_events_update_metrics():
    events = EventBus()
    collector = MetricsCollector(events)

    try:
        await events.emit(
            EVENT_NETWORK_FRAME_SENT,
            {"source": "tcp.client"},
        )
        await events.emit(
            EVENT_NETWORK_FRAME_RECEIVED,
            {"source": "tcp.server"},
        )

        snap = collector.snapshot()

        assert snap.total_frames_sent == 1
        assert snap.total_frames_received == 1
        assert any(
            "Network frame sent" in summary
            for _, _, summary in snap.recent_events
        )
        assert any(
            "Network frame received" in summary
            for _, _, summary in snap.recent_events
        )

    finally:
        collector.stop()


@pytest.mark.asyncio
async def test_success_and_failure_rates_ignore_submitted_and_retried_tasks():
    events = EventBus()
    collector = MetricsCollector(events)

    try:
        for i in range(5):
            await events.emit(
                EVENT_TASK_CREATED,
                {"name": f"task-{i}"},
            )

        for i in range(3):
            await events.emit(
                "task.retried",
                {"task_id": f"task-{i}", "attempt": 2},
            )

        await events.emit(EVENT_TASK_COMPLETED, {"task_id": "task-1"})
        await events.emit(EVENT_TASK_COMPLETED, {"task_id": "task-2"})
        await events.emit(EVENT_TASK_FAILED, {"task_id": "task-3"})

        snap = collector.snapshot()

        assert snap.total_tasks_submitted == 5
        assert snap.total_tasks_retried == 3
        assert snap.total_tasks_completed == 2
        assert snap.total_tasks_failed == 1
        assert snap.success_rate == 66.67
        assert snap.failure_rate == 33.33
        assert snap.success_rate + snap.failure_rate == 100.0

    finally:
        collector.stop()


def test_metrics_input_validation():
    collector = MetricsCollector(EventBus())

    try:
        with pytest.raises(ValueError):
            collector.record_duration(-1)

        with pytest.raises(TypeError):
            collector.record_duration("invalid")

        with pytest.raises(ValueError):
            collector.record_duration(float("nan"))

        with pytest.raises(ValueError):
            collector.record_duration(float("inf"))

        with pytest.raises(ValueError):
            collector.record_duration(float("-inf"))

        with pytest.raises(ValueError):
            collector.record_duration(10**10000)

        with pytest.raises(ValueError):
            collector.record_frame_sent(-1)

        with pytest.raises(TypeError):
            collector.record_frame_received(1.5)

        for invalid_count in (True, "2"):
            with pytest.raises(TypeError):
                collector.record_frame_sent(invalid_count)

            with pytest.raises(TypeError):
                collector.record_frame_received(invalid_count)

        assert collector.snapshot().avg_task_duration_sec == 0.0

    finally:
        collector.stop()


def test_metrics_collector_history_limit_validation():
    events = EventBus()

    with pytest.raises(
        TypeError,
        match="max_log_history must be an integer",
    ):
        MetricsCollector(events, max_log_history=1.5)

    with pytest.raises(
        TypeError,
        match="max_log_history must be an integer",
    ):
        MetricsCollector(events, max_log_history=True)

    with pytest.raises(
        TypeError,
        match="max_log_history must be an integer",
    ):
        MetricsCollector(events, max_log_history="20")

    with pytest.raises(
        ValueError,
        match="max_log_history must be at least 1",
    ):
        MetricsCollector(events, max_log_history=0)

    with pytest.raises(
        ValueError,
        match="max_log_history must be at least 1",
    ):
        MetricsCollector(events, max_log_history=-1)

    collector = MetricsCollector(events, max_log_history=2)

    try:
        assert collector.max_log_history == 2
    finally:
        collector.stop()


@pytest.mark.asyncio
async def test_metrics_event_history_keeps_only_recent_events():
    events = EventBus()
    collector = MetricsCollector(events, max_log_history=3)

    try:
        for i in range(5):
            await events.emit(
                f"custom.event.{i}",
                {},
            )

        recent_events = collector.snapshot().recent_events

        assert len(recent_events) == 3

        event_names = [name for _, name, _ in recent_events]

        assert event_names == [
            "custom.event.2",
            "custom.event.3",
            "custom.event.4",
        ]

    finally:
        collector.stop()


def test_average_duration_does_not_overflow():
    collector = MetricsCollector(EventBus())

    try:
        collector.record_duration(sys.float_info.max)
        collector.record_duration(sys.float_info.max)

        average = collector.snapshot().avg_task_duration_sec

        assert math.isfinite(average)
        assert average == sys.float_info.max

    finally:
        collector.stop()


def test_duration_sample_count_tracks_rolling_history():
    collector = MetricsCollector(EventBus())

    try:
        assert collector.snapshot().duration_sample_count == 0

        for duration in range(1, 53):
            collector.record_duration(duration)

        snap = collector.snapshot()

        assert snap.duration_sample_count == 50
        assert snap.avg_task_duration_sec == 27.5
        assert snap.min_task_duration_sec == 3.0
        assert snap.max_task_duration_sec == 52.0

    finally:
        collector.stop()


def test_zero_duration_is_counted_correctly():
    collector = MetricsCollector(EventBus())

    try:
        collector.record_duration(0.0)
        collector.record_duration(2.0)
        collector.record_duration(4.0)

        snap = collector.snapshot()

        assert snap.duration_sample_count == 3
        assert snap.avg_task_duration_sec == 2.0
        assert snap.min_task_duration_sec == 0.0
        assert snap.max_task_duration_sec == 4.0

    finally:
        collector.stop()
