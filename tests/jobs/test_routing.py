"""Tests for small/large cutout queue routing."""

from __future__ import annotations

import pytest

from fornax_cutouts.config import CONFIG
from fornax_cutouts.constants import CUTOUTS_QUEUE, HIGH_MEM_QUEUE, LARGE_CUTOUTS_QUEUE
from fornax_cutouts.jobs.routing import (
    async_cutout_queue,
    count_small_and_large,
    is_large_cutout,
    resolve_mission,
    sync_cutout_route,
)
from fornax_cutouts.models.cutouts import FilenameLookupResponse
from fornax_cutouts.sources import AbstractMissionSource, MissionMetadata, cutout_registry
from fornax_cutouts.utils.units import SizeSpec


class _RoutingSource(AbstractMissionSource):
    metadata = MissionMetadata(name="routing", pixel_size=0.5, max_cutout_size=4000, filter=["g"], survey=[])
    source_file_patterns = ("*/routing/*",)

    def get_filenames(self, position, filter=None, **kwargs):
        return [
            FilenameLookupResponse(mission="routing", target=target, filenames=[])
            for target in (position if isinstance(position, list) else [position])
        ]


@pytest.fixture
def routing_source():
    snapshot = dict(cutout_registry._SOURCES)
    cutout_registry._SOURCES.clear()
    cutout_registry._SOURCES["routing"] = _RoutingSource()
    if hasattr(cutout_registry, "_VALID_SOURCES"):
        del cutout_registry._VALID_SOURCES
    yield
    cutout_registry._SOURCES.clear()
    cutout_registry._SOURCES.update(snapshot)
    if hasattr(cutout_registry, "_VALID_SOURCES"):
        del cutout_registry._VALID_SOURCES


def test_resolve_mission_returns_registered_name(routing_source):
    assert resolve_mission("s3://bucket/other.fits", mission="routing") == "routing"


def test_resolve_mission_infers_placeholder_from_filename(routing_source):
    assert resolve_mission("s3://bucket/routing/file.fits", mission="sync") == "routing"


def test_resolve_mission_returns_default_when_unknown(routing_source):
    assert resolve_mission("s3://bucket/other.fits", mission="sync", default="sync") == "sync"


def test_pixel_cutout_at_threshold_is_small(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    assert is_large_cutout(SizeSpec(x=10, y=10, units="px")) is False


def test_pixel_cutout_over_threshold_is_large(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    assert is_large_cutout({"x": 11, "y": 10, "units": "px"}) is True


def test_angular_cutout_without_plate_scale_is_large():
    assert is_large_cutout(SizeSpec(x=2, units="s")) is True


def test_angular_cutout_uses_mission_plate_scale(routing_source, monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    # 2 arcsec / 0.5 arcsec/px = 4 px on each side, area 16.
    assert is_large_cutout(SizeSpec(x=2, units="s"), mission="routing") is False
    assert is_large_cutout(SizeSpec(x=10, units="s"), mission="routing") is True


def test_count_small_and_large(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    descriptors = [
        {"size": {"x": 5, "y": 5, "units": "px"}, "source_file": "a.fits"},
        {"size": {"x": 20, "y": 20, "units": "px"}, "source_file": "b.fits"},
        {"size": {"x": 4, "y": 4, "units": "px"}, "source_file": "c.fits"},
    ]
    assert count_small_and_large(descriptors) == (2, 1)


def test_async_cutout_queue(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    assert async_cutout_queue(SizeSpec(x=5, units="px")) == CUTOUTS_QUEUE
    assert async_cutout_queue(SizeSpec(x=20, units="px")) == LARGE_CUTOUTS_QUEUE


def test_sync_small_cutout_uses_cutouts_queue(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    assert sync_cutout_route(SizeSpec(x=5, units="px")) == (CUTOUTS_QUEUE, 0)


def test_sync_large_cutout_uses_large_queue_when_workers_exist(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    monkeypatch.setattr(
        "fornax_cutouts.jobs.routing.get_pool_size_for_queue",
        lambda queue: {LARGE_CUTOUTS_QUEUE: 2},
    )
    assert sync_cutout_route(SizeSpec(x=20, units="px")) == (LARGE_CUTOUTS_QUEUE, 0)


def test_sync_large_cutout_falls_back_to_high_mem(monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    monkeypatch.setattr(
        "fornax_cutouts.jobs.routing.get_pool_size_for_queue",
        lambda queue: {LARGE_CUTOUTS_QUEUE: 0},
    )
    assert sync_cutout_route(SizeSpec(x=20, units="px")) == (HIGH_MEM_QUEUE, 2)


def test_sync_color_preview_is_large_if_any_source_is_large(routing_source, monkeypatch):
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 100)
    monkeypatch.setattr(
        "fornax_cutouts.jobs.routing.get_pool_size_for_queue",
        lambda queue: {LARGE_CUTOUTS_QUEUE: 1},
    )
    queue, priority = sync_cutout_route(
        SizeSpec(x=10, units="s"),
        source_files=["s3://bucket/other.fits", "s3://bucket/routing/file.fits"],
    )
    # Unresolved angular size is treated as large.
    assert (queue, priority) == (LARGE_CUTOUTS_QUEUE, 0)
