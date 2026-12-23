"""Queue routing for cutout tasks."""

from __future__ import annotations

from fornax_cutouts.app.celery_app import get_pool_size_for_queue
from fornax_cutouts.config import CONFIG
from fornax_cutouts.constants import CUTOUTS_QUEUE, HIGH_MEM_QUEUE, LARGE_CUTOUTS_QUEUE, PLACEHOLDER_MISSIONS
from fornax_cutouts.sources import cutout_registry
from fornax_cutouts.utils.units import SizeSpec, size_spec_to_pixel_area

SYNC_PRIORITY = 0
ASYNC_CUTOUT_PRIORITY = 2
LOWEST_PRIORITY = 2


def resolve_mission(source_file: str, mission: str = "", default: str | None = None) -> str | None:
    """Return a registered mission name, or ``default`` when none can be resolved.

    A non-placeholder ``mission`` is returned when it is registered. Otherwise the
    source filename is matched against registered source patterns.
    """
    if mission not in PLACEHOLDER_MISSIONS:
        try:
            cutout_registry.get_mission(mission)
        except ValueError:
            pass
        else:
            return mission
    if source_file:
        inferred = cutout_registry.infer_mission(source_file)
        if inferred:
            return inferred
    return default


def _plate_scale(mission: str | None) -> float | None:
    if mission is None:
        return None
    try:
        return cutout_registry.get_mission(mission).metadata.pixel_size
    except ValueError:
        return None


def is_large_cutout(size: SizeSpec | dict, mission: str = "", source_file: str = "") -> bool:
    """Return True when estimated pixel area exceeds the large-cutout threshold.

    Angular sizes that cannot be converted are treated as large so they do not
    land on the small-cutout workers.
    """
    resolved = resolve_mission(source_file, mission)
    area = size_spec_to_pixel_area(size, _plate_scale(resolved))
    if area is None:
        return True
    return area > CONFIG.cutout.large_pixel_area


def count_small_and_large(descriptors: list[dict]) -> tuple[int, int]:
    large = sum(
        1
        for descriptor in descriptors
        if is_large_cutout(
            descriptor["size"],
            mission=descriptor.get("mission", ""),
            source_file=descriptor["source_file"],
        )
    )
    return len(descriptors) - large, large


def cutout_workers_available() -> tuple[int, int]:
    totals = get_pool_size_for_queue([CUTOUTS_QUEUE, LARGE_CUTOUTS_QUEUE])
    return totals[CUTOUTS_QUEUE], totals[LARGE_CUTOUTS_QUEUE]


def async_cutout_queue(size: SizeSpec | dict, mission: str = "", source_file: str = "") -> str:
    if is_large_cutout(size, mission=mission, source_file=source_file):
        return LARGE_CUTOUTS_QUEUE
    return CUTOUTS_QUEUE


def sync_cutout_route(
    size: SizeSpec | dict,
    mission: str = "",
    source_files: list[str] | None = None,
) -> tuple[str, int]:
    """Return ``(queue, priority)`` for a synchronous cutout or color preview."""
    try:
        files = source_files or [""]
        large = any(is_large_cutout(size, mission=mission, source_file=source_file) for source_file in files)
        if not large:
            return CUTOUTS_QUEUE, SYNC_PRIORITY
        if get_pool_size_for_queue(LARGE_CUTOUTS_QUEUE)[LARGE_CUTOUTS_QUEUE] > 0:
            return LARGE_CUTOUTS_QUEUE, SYNC_PRIORITY
    except ValueError:
        pass
    return HIGH_MEM_QUEUE, LOWEST_PRIORITY
