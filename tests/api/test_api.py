"""Tests for the API"""

import asyncio
import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from xml.etree import ElementTree as ET

import fakeredis
import pytest
from celery.exceptions import TaskRevokedError
from fastapi.testclient import TestClient
from kombu.exceptions import OperationalError
from vo_models.uws.types import ExecutionPhase
from vo_models.voresource.types import UTCTimestamp

from fornax_cutouts.app.api import main_app
from fornax_cutouts.auth import auth_registry
from fornax_cutouts.config import CONFIG
from fornax_cutouts.jobs.redis import RedisKeys, async_redis_client_factory
from fornax_cutouts.jobs.results import CutoutResults
from fornax_cutouts.models.auth import Principal
from fornax_cutouts.models.base import TargetPosition
from fornax_cutouts.models.cutouts import CutoutResponse, FilenameLookupResponse, FilenameWithMetadata
from fornax_cutouts.models.metadata import FilenameRequest, MultiMissionCutoutRequest
from fornax_cutouts.routes.v1.cutouts.async_uws import _owner_id_from_principal
from fornax_cutouts.sources import AbstractMissionSource, MissionMetadata, cutout_registry
from fornax_cutouts.utils.exceptions import SourceFileResolutionException, UnsupportedParameterError

_SYNC_RA = 188.27856215089
_SYNC_DEC = 82.56394517878
_SYNC_SIZE = 300
_SYNC_FILENAME = "s3://example/source/file.fits"
_SYNC_RED = "s3://example/source/red.fits"
_SYNC_GREEN = "s3://example/source/green.fits"
_SYNC_BLUE = "s3://example/source/blue.fits"

_OBJECT_NAME = "tadpole galaxy"
_OBJECT_POS = TargetPosition(123.0, 45.0)
_POSITIONS = ["10.0, 20.0", "30.0, 40.0", "50.0, 60.0"]
_MIXED_POSITIONS = ["10.0, 20.0", _OBJECT_NAME, "30.0, 40.0"]

_ASYNC_JOB_FORM = {
    "RUNID": "test-run-id",
    "generate_preview": "true",
    "position": _POSITIONS,
    "size": "256",
    "fake_source.stack_file": "data",
    "fake_source.survey": "s",
    "fake_source.filter": ["a", "b"],
}

_FORMAT_FORM = {
    "position": ["m101"],
    "size": "4",
    "fake_source.filter": ["a", "b"],
}

_MIXED_COUNT_FORM = {
    "position": _MIXED_POSITIONS,
    "fake_source": '{"filter": ["g"], "survey": ["s"], "stack_file": ["data"]}',
}

_SINGLE_CUTOUT_RESULT = {
    "mission": "sync",
    "position": {"ra": _SYNC_RA, "dec": _SYNC_DEC},
    "size_px": [_SYNC_SIZE, _SYNC_SIZE],
    "science": "s3://bucket/cutouts/sync/job/file.fits",
    "preview": "s3://bucket/cutouts/sync/job/file.jpg",
}

_COLOR_CUTOUT_RESULT = {
    "mission": "sync",
    "position": {"ra": _SYNC_RA, "dec": _SYNC_DEC},
    "size_px": [_SYNC_SIZE, _SYNC_SIZE],
    "preview": "s3://bucket/cutouts/sync/job/color.jpg",
}

_ZERO_RESULT_STATUS = {
    "pending_jobs": 0,
    "queued_jobs": 0,
    "executing_jobs": 0,
    "completed_jobs": 0,
    "skipped_jobs": 0,
    "failed_jobs": 0,
    "total_jobs": 0,
}

_XLINK_HREF = "{http://www.w3.org/1999/xlink}href"


def _xml(text):
    return ET.fromstring(text)


def _xml_text(root, tag):
    element = root.find(f".//{{*}}{tag}")
    assert element is not None
    return element.text


def _xml_local(tag):
    return tag.split("}")[-1]


def _job_ids_from_list(root):
    return [element.get("id") for element in root.iter() if _xml_local(element.tag) == "jobref"]


def _result_hrefs(root):
    return {
        element.get("id"): element.get(_XLINK_HREF) or element.get("href")
        for element in root.iter()
        if _xml_local(element.tag) == "result"
    }


def _params_by_id(root):
    params = {}
    for element in root.iter():
        if _xml_local(element.tag) == "parameter" and element.get("id"):
            params.setdefault(element.get("id"), []).append(element.text)
    return params


def _bust_valid_sources():
    if hasattr(cutout_registry, "_VALID_SOURCES"):
        del cutout_registry._VALID_SOURCES


def _offloaded_funcs(monkeypatch):
    """Spy on asyncio.to_thread; return a list that will be populated with callables offloaded to a thread."""
    recorded = []
    orig_to_thread = asyncio.to_thread

    async def spy(func, /, *args, **kwargs):
        recorded.append(func)
        return await orig_to_thread(func, *args, **kwargs)

    monkeypatch.setattr(asyncio, "to_thread", spy)
    return recorded


def _offloaded_names(recorded: list[Callable]) -> list[str | None]:
    """Get the names of the callables in "recorded" (what was offloaded to a thread)."""
    return [getattr(fn, "__name__", None) for fn in recorded]


class FakeSource(AbstractMissionSource):
    """Fake mission to exercise route behavior."""

    metadata: MissionMetadata = MissionMetadata(
        name="fake_source",
        pixel_size=0.55,
        max_cutout_size=4,
        filter=["a", "b"],
        survey=["c", "d"],
    )

    def __init__(self):
        self.count_calls = []
        self.filename_calls = []

    def get_filenames(self, position, filter=None, **kwargs):
        positions = position if isinstance(position, list) else [position]
        self.filename_calls.append({"position": list(positions), "filter": filter, **kwargs})
        target = positions[0] if positions else TargetPosition(ra=210.8023, dec=54.34875)
        return [
            FilenameLookupResponse(
                mission="fake_source",
                target=target,
                filenames=[FilenameWithMetadata(filename="example.fits")],
            )
        ]

    def get_count(self, position, filter=None, **kwargs):
        positions = position if isinstance(position, list) else [position]
        self.count_calls.append({"position": list(positions), "filter": filter, **kwargs})
        return 42


def _celery_result(payload):
    result = MagicMock()
    result.ready.return_value = True
    result.get.return_value = payload
    return result


def _created_job_id(response):
    return response.headers["location"].rstrip("/").split("/")[-1]


def _submit_job(client) -> str:
    response = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
    assert response.status_code == 303
    return _created_job_id(response)


@contextmanager
def _as_principal(principal: Principal | None) -> Iterator[None]:
    async def resolve():
        return principal

    main_app.dependency_overrides[auth_registry.resolve_principal] = resolve
    try:
        yield
    finally:
        main_app.dependency_overrides.pop(auth_registry.resolve_principal, None)


def _job_uws(redis, job_id):
    return redis.json().get(RedisKeys(job_id).uws)


def _set_job_result_counts(
    redis,
    job_id,
    *,
    pending=0,
    queued=0,
    executing=0,
    completed=0,
    skipped=0,
    failed=0,
    total=0,
):
    keys = RedisKeys(job_id)
    redis.delete(keys.pending_tasks, keys.failed_tasks)
    for _ in range(pending):
        redis.rpush(keys.pending_tasks, "pending")
    for _ in range(failed):
        redis.rpush(keys.failed_tasks, "failed")
    redis.set(keys.queued_task_count, queued)
    redis.set(keys.executing_task_count, executing)
    redis.set(keys.completed_task_count, completed)
    redis.set(keys.skipped_task_count, skipped)
    redis.set(keys.total_task_count, total)


@pytest.fixture
def api():
    sources_snapshot = dict(cutout_registry._SOURCES)
    overrides_snapshot = dict(main_app.dependency_overrides)

    source = FakeSource()
    cutout_registry._SOURCES.clear()
    _bust_valid_sources()
    cutout_registry._SOURCES["fake_source"] = source
    _bust_valid_sources()

    server = fakeredis.FakeServer()
    sync_redis = fakeredis.FakeRedis(server=server, decode_responses=True)
    async_redis = fakeredis.aioredis.FakeRedis(server=server, decode_responses=True)
    main_app.dependency_overrides[async_redis_client_factory] = lambda: async_redis

    try:
        with (
            patch("fornax_cutouts.app.api.discover_sources"),
            patch("fornax_cutouts.app.api.sync_redis_client_factory", return_value=sync_redis),
            patch("fornax_cutouts.routes.v1.cutouts.async_uws.schedule_job") as mock_schedule,
            patch("fornax_cutouts.routes.v1.cutouts.sync.execute_cutout") as mock_cutout,
            patch("fornax_cutouts.routes.v1.cutouts.sync.execute_color_preview") as mock_color,
            TestClient(main_app) as test_client,
        ):
            mock_cutout.apply_async.return_value = _celery_result(_SINGLE_CUTOUT_RESULT)
            mock_color.apply_async.return_value = _celery_result(_COLOR_CUTOUT_RESULT)
            yield SimpleNamespace(
                client=test_client,
                schedule_job=mock_schedule,
                execute_cutout=mock_cutout,
                execute_color_preview=mock_color,
                source=source,
                redis=sync_redis,
            )
    finally:
        sync_redis.flushall()
        cutout_registry._SOURCES.clear()
        cutout_registry._SOURCES.update(sources_snapshot)
        _bust_valid_sources()
        main_app.dependency_overrides.clear()
        main_app.dependency_overrides.update(overrides_snapshot)


@pytest.fixture
def client(api):
    return api.client


@pytest.fixture
def job_id(client):
    response = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
    assert response.status_code == 303
    return _created_job_id(response)


class TestHealth:
    def test_health(self, client):
        response = client.get("/api/health")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ok"
        assert "timestamp" in body


class TestSync:
    def test_single_cutout(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["science"] == _SINGLE_CUTOUT_RESULT["science"]
        assert body["preview"] == _SINGLE_CUTOUT_RESULT["preview"]

        call = api.execute_cutout.apply_async.call_args
        kwargs = call.kwargs["kwargs"]
        assert kwargs["source_file"] == _SYNC_FILENAME
        assert kwargs["target"] == TargetPosition(_SYNC_RA, _SYNC_DEC)
        assert kwargs["size"] == {"x": _SYNC_SIZE, "y": _SYNC_SIZE, "units": "px"}
        assert kwargs["generate_science"] is True
        assert kwargs["generate_preview"] is True
        assert kwargs["mission"] == "sync"
        assert kwargs["output_dir"].endswith(f"cutouts/sync/{kwargs['job_id']}")
        assert call.kwargs["priority"] == 0
        assert call.kwargs["expires"] == CONFIG.redis.timeout
        assert call.kwargs["task_id"].startswith(f"sync-single-{kwargs['job_id']}-")

    def test_color_preview(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
            },
        )
        assert response.status_code == 200
        assert response.json()["preview"] == _COLOR_CUTOUT_RESULT["preview"]

        call = api.execute_color_preview.apply_async.call_args
        kwargs = call.kwargs["kwargs"]
        assert kwargs["red"] == _SYNC_RED
        assert kwargs["green"] == _SYNC_GREEN
        assert kwargs["blue"] == _SYNC_BLUE
        assert kwargs["target"] == TargetPosition(_SYNC_RA, _SYNC_DEC)
        assert kwargs["size"] == {"x": _SYNC_SIZE, "y": _SYNC_SIZE, "units": "px"}
        assert call.kwargs["priority"] == 0
        assert call.kwargs["expires"] == CONFIG.redis.timeout
        assert call.kwargs["task_id"].startswith("sync-color-")

    def test_single_cutout_timeout(self, api, monkeypatch):
        monkeypatch.setattr(CONFIG.redis, "timeout", 0)
        result = MagicMock()
        result.ready.return_value = False
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 504
        assert "did not complete" in response.json()["detail"]
        result.revoke.assert_called_once_with(terminate=False)

    def test_single_cutout_timeout_when_revoke_fails(self, api, monkeypatch, caplog):
        monkeypatch.setattr(CONFIG.redis, "timeout", 0)
        result = MagicMock(id="sync-task")
        result.ready.return_value = False
        result.revoke.side_effect = OperationalError("broker unavailable")
        api.execute_cutout.apply_async.return_value = result

        with TestClient(main_app, raise_server_exceptions=False) as client:
            response = client.get(
                "/api/v0/cutouts/sync/single",
                params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
            )

        assert response.status_code == 504
        assert "did not complete" in response.json()["detail"]
        assert "broker unavailable" not in response.text
        assert any(
            record.event == "sync_cutout_revoke_failed" and record.task_id == "sync-task"
            for record in caplog.records
            if hasattr(record, "event")
        )

    def test_color_preview_timeout(self, api, monkeypatch):
        monkeypatch.setattr(CONFIG.redis, "timeout", 0)
        result = MagicMock()
        result.ready.return_value = False
        api.execute_color_preview.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
            },
        )
        assert response.status_code == 504
        assert "did not complete" in response.json()["detail"]
        result.revoke.assert_called_once_with(terminate=False)

    def test_single_cutout_source_file_not_found_returns_404(self, api):
        result = MagicMock()
        result.ready.return_value = True
        result.get.side_effect = SourceFileResolutionException(_SYNC_FILENAME)
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 404
        assert response.json()["detail"] == f"Source file {_SYNC_FILENAME} could not be resolved"

    def test_single_cutout_result_arriving_after_timeout_returns_504(self, api, monkeypatch):
        monkeypatch.setattr(CONFIG.redis, "timeout", 0.01)
        result = _celery_result(_SINGLE_CUTOUT_RESULT)

        def late_result():
            time.sleep(0.05)
            return True

        result.ready.side_effect = late_result
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 504
        result.get.assert_not_called()

    def test_single_cutout_poll_failure_returns_500(self, api):
        result = MagicMock()
        result.ready.side_effect = TimeoutError("backend unavailable")
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 500
        assert response.json()["detail"] == "Cutout task failed"
        result.revoke.assert_not_called()

    def test_single_cutout_enqueue_failure_is_not_a_result_timeout(self, api):
        api.execute_cutout.apply_async.side_effect = TimeoutError("broker unavailable")
        with TestClient(main_app, raise_server_exceptions=False) as client:
            response = client.get(
                "/api/v0/cutouts/sync/single",
                params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
            )
        assert response.status_code == 500
        assert "broker unavailable" not in response.text

    def test_single_cutout_task_failure(self, api):
        result = MagicMock()
        result.ready.return_value = True
        result.get.side_effect = RuntimeError("celery failed")
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 500
        assert response.json()["detail"] == "Cutout task failed"
        assert "celery failed" not in response.text

    @pytest.mark.parametrize(
        ("reason", "status_code", "detail"),
        [
            ("revoked", 500, "Cutout task was revoked"),
            ("expired", 504, "Cutout task expired before starting"),
        ],
    )
    def test_single_cutout_task_revoked(self, api, reason, status_code, detail):
        result = MagicMock()
        result.ready.return_value = True
        result.get.side_effect = TaskRevokedError(reason)
        api.execute_cutout.apply_async.return_value = result
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == status_code
        assert response.json()["detail"] == detail
        result.revoke.assert_not_called()

    def test_single_cutout_no_data_returns_204(self, api):
        api.execute_cutout.apply_async.return_value = _celery_result(None)
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 204
        assert response.content == b""

    def test_color_preview_no_data_returns_204(self, api):
        api.execute_color_preview.apply_async.return_value = _celery_result(None)
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
            },
        )
        assert response.status_code == 204
        assert response.content == b""

    def test_sync_openapi_documents_error_and_empty_responses(self, api):
        schema = api.client.get("/openapi.json").json()
        for path in ("/api/v0/cutouts/sync/single", "/api/v0/cutouts/sync/color"):
            responses = schema["paths"][path]["get"]["responses"]
            assert {"204", "404", "500", "504"}.issubset(responses)

    def test_single_cutout_enqueues_off_loop(self, api, monkeypatch):
        recorded = _offloaded_funcs(monkeypatch)
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 200
        assert api.execute_cutout.apply_async in recorded

    def test_color_preview_enqueues_off_loop(self, api, monkeypatch):
        recorded = _offloaded_funcs(monkeypatch)
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
            },
        )
        assert response.status_code == 200
        assert api.execute_color_preview.apply_async in recorded

    def test_single_cutout_signs_s3_urls_off_loop(self, api, monkeypatch):
        recorded = _offloaded_funcs(monkeypatch)
        monkeypatch.setattr(CONFIG.storage, "prefix", "s3://bucket")
        monkeypatch.setattr(CONFIG.storage, "return_signed_urls", True)
        monkeypatch.setattr("fornax_cutouts.routes.v1.cutouts.sync._s3_fs", None, raising=False)
        mock_fs = MagicMock()
        mock_fs.sign.side_effect = lambda path, expiration=None: f"signed:{path}"
        with patch("fornax_cutouts.routes.v1.cutouts.sync.filesystem", return_value=mock_fs):
            response = api.client.get(
                "/api/v0/cutouts/sync/single",
                params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
            )
        assert response.status_code == 200
        body = response.json()
        assert body["science"] == f"signed:{_SINGLE_CUTOUT_RESULT['science']}"
        assert body["preview"] == f"signed:{_SINGLE_CUTOUT_RESULT['preview']}"
        assert mock_fs.sign.call_count == 2
        assert "_public_cutout_urls" in _offloaded_names(recorded)

    def test_single_cutout_rectangular(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={
                "filename": _SYNC_FILENAME,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 300,
                "size_y": 150,
            },
        )
        assert response.status_code == 200
        kwargs = api.execute_cutout.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["size"] == {"x": 300.0, "y": 150.0, "units": "px"}

    def test_single_cutout_forwards_angular_size(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={
                "filename": _SYNC_FILENAME,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 55,
                "units": "s",
            },
        )
        assert response.status_code == 200
        kwargs = api.execute_cutout.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["size"] == {"x": 55.0, "y": 55.0, "units": "s"}

    def test_color_preview_forwards_angular_size(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 1,
                "units": "m",
            },
        )
        assert response.status_code == 200
        kwargs = api.execute_color_preview.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["size"] == {"x": 1.0, "y": 1.0, "units": "m"}

    def test_single_cutout_strips_local_prefix(self, api, monkeypatch):
        monkeypatch.setattr(CONFIG.storage, "prefix", "/data")
        monkeypatch.setattr(CONFIG.storage, "return_signed_urls", False)
        payload = {
            **_SINGLE_CUTOUT_RESULT,
            "science": "/data/cutouts/sync/job/file.fits",
            "preview": "/data/cutouts/sync/job/file.jpg",
        }
        api.execute_cutout.apply_async.return_value = _celery_result(payload)
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["science"] == "/cutouts/sync/job/file.fits"
        assert body["preview"] == "/cutouts/sync/job/file.jpg"

    def test_single_cutout_rejects_angular_size_over_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("s3://example/source/*",))
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": 1, "units": "d"},
        )
        assert response.status_code == 422
        assert "fake_source" in response.json()["detail"]
        assert "4 px" in response.json()["detail"]
        api.execute_cutout.apply_async.assert_not_called()

    def test_single_cutout_rejects_pixel_size_over_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("s3://example/source/*",))
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": 5},
        )
        assert response.status_code == 422
        api.execute_cutout.apply_async.assert_not_called()

    def test_single_cutout_allows_angular_size_within_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("s3://example/source/*",))
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": 2, "units": "s"},
        )
        assert response.status_code == 200

    def test_color_preview_rejects_size_over_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("*/blue.fits",))
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 1,
                "units": "m",
            },
        )
        assert response.status_code == 422
        assert "fake_source" in response.json()["detail"]
        api.execute_color_preview.apply_async.assert_not_called()

    def test_single_cutout_preview_size_defaults_to_none(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={"filename": _SYNC_FILENAME, "ra": _SYNC_RA, "dec": _SYNC_DEC, "size": _SYNC_SIZE},
        )
        assert response.status_code == 200
        kwargs = api.execute_cutout.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["preview_size_px"] is None

    def test_single_cutout_forwards_preview_size(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={
                "filename": _SYNC_FILENAME,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
                "preview_size_px": 123,
            },
        )
        assert response.status_code == 200
        kwargs = api.execute_cutout.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["preview_size_px"] == 123

    def test_color_preview_forwards_preview_size(self, api):
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
                "preview_size_px": 123,
            },
        )
        assert response.status_code == 200
        kwargs = api.execute_color_preview.apply_async.call_args.kwargs["kwargs"]
        assert kwargs["preview_size_px"] == 123

    @pytest.mark.parametrize("preview_size_px", [0, -5, 1.5])
    def test_single_cutout_rejects_invalid_preview_size(self, api, preview_size_px):
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={
                "filename": _SYNC_FILENAME,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": _SYNC_SIZE,
                "preview_size_px": preview_size_px,
            },
        )
        assert response.status_code == 422
        api.execute_cutout.apply_async.assert_not_called()

    def test_single_cutout_rejects_preview_size_over_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("s3://example/source/*",))
        response = api.client.get(
            "/api/v0/cutouts/sync/single",
            params={
                "filename": _SYNC_FILENAME,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 2,
                "preview_size_px": 5,
            },
        )
        assert response.status_code == 422
        assert "preview size of 5 px" in response.json()["detail"]
        api.execute_cutout.apply_async.assert_not_called()

    def test_color_preview_rejects_preview_size_over_inferred_mission_max(self, api, monkeypatch):
        monkeypatch.setattr(api.source, "source_file_patterns", ("*/blue.fits",))
        response = api.client.get(
            "/api/v0/cutouts/sync/color",
            params={
                "red": _SYNC_RED,
                "green": _SYNC_GREEN,
                "blue": _SYNC_BLUE,
                "ra": _SYNC_RA,
                "dec": _SYNC_DEC,
                "size": 2,
                "preview_size_px": 5,
            },
        )
        assert response.status_code == 422
        assert "preview size of 5 px" in response.json()["detail"]
        api.execute_color_preview.apply_async.assert_not_called()


class TestMetadata:
    def test_all_missions(self, client):
        response = client.get("/api/v0/missions")
        assert response.status_code == 200
        body = response.json()
        assert body["fake_source"]["name"] == "fake_source"
        assert body["fake_source"]["filter"] == ["a", "b"]

    def test_single_mission(self, client):
        response = client.get("/api/v0/missions/fake_source")
        assert response.status_code == 200
        body = response.json()
        assert body["name"] == "fake_source"
        assert body["survey"] == ["c", "d"]

    def test_unknown_mission(self, client):
        response = client.get("/api/v0/missions/not-a-mission")
        assert response.status_code == 404

    def test_count_resolves_names(self, api):
        response = api.client.post("/api/v0/filenames/count", data=_MIXED_COUNT_FORM)
        assert response.status_code == 200
        assert response.json()["total_files"] == 42

        call = cutout_registry.get_mission("fake_source").count_calls[-1]
        assert call["position"] == [TargetPosition(10.0, 20.0), TargetPosition(30.0, 40.0)]
        assert call["filter"] == ["g"]
        assert call["survey"] == ["s"]
        assert call["stack_file"] == ["data"]

    def test_count_drops_unresolved_names(self, api):
        response = api.client.post("/api/v0/filenames/count", data=_MIXED_COUNT_FORM)
        assert response.status_code == 200
        call = cutout_registry.get_mission("fake_source").count_calls[-1]
        assert call["position"] == [TargetPosition(10.0, 20.0), TargetPosition(30.0, 40.0)]

    @pytest.mark.parametrize(
        ("method", "url", "form"),
        [
            ("get_filenames", "/api/v0/filenames", _MIXED_COUNT_FORM),
            ("get_filenames", "/api/v0/filenames/fake_source", {"position": ["10.0, 20.0"], "filter": "z"}),
            ("get_count", "/api/v0/filenames/count", _MIXED_COUNT_FORM),
            ("get_count", "/api/v0/filenames/fake_source/count", {"position": ["10.0, 20.0"], "filter": "z"}),
        ],
    )
    def test_unsupported_parameter_returns_400(self, api, monkeypatch, method, url, form):
        def raise_unsupported(*args, **kwargs):
            raise UnsupportedParameterError("filter", reason="'z' is not available", mission="fake_source")

        monkeypatch.setattr(api.source, method, raise_unsupported)

        response = api.client.post(url, data=form)

        assert response.status_code == 400
        assert response.json() == {
            "detail": "Parameter 'filter' is not supported by mission 'fake_source': 'z' is not available"
        }


class TestRequestFormats:
    def test_dot_notation_request(self, api):
        response = api.client.post("/api/v0/cutouts/async", data=_FORMAT_FORM, follow_redirects=False)
        assert response.status_code == 303
        job_id = _created_job_id(response)
        assert response.headers["location"] == f"/api/v0/cutouts/async/{job_id}"
        job = _job_uws(api.redis, job_id)
        assert job["parameters"]["generate_science"] is True
        assert job["parameters"]["generate_preview"] is False
        assert job["parameters"]["fake_source"] == {"filter": ["a", "b"]}

    def test_same_form_works_for_async_and_filenames(self, api):
        filename_request = FilenameRequest(survey=["c"], filter=["a"])
        form_data = {
            k: json.dumps(v) if isinstance(v, dict) else v
            for k, v in MultiMissionCutoutRequest(missions={"fake_source": filename_request}, position=["m101"], size=4)
            .model_dump(exclude_none=True)
            .items()
        }

        async_response = api.client.post("/api/v0/cutouts/async", data=form_data, follow_redirects=False)
        assert async_response.status_code == 303
        job_id = _created_job_id(async_response)
        assert async_response.headers["location"] == f"/api/v0/cutouts/async/{job_id}"
        api.schedule_job.apply_async.assert_called_once_with(
            task_id=f"schedule_job-{job_id}",
            kwargs={"job_id": job_id},
        )

        filenames_response = api.client.post("/api/v0/filenames", data=form_data)
        assert filenames_response.status_code == 200
        assert filenames_response.json()["total_files"] == 1
        assert api.source.filename_calls

    def test_invalid_mission_filter_type_is_rejected(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={
                "position": ["m101"],
                "size": "4",
                "fake_source": '{"filter": {"my filter": "val"}}',
            },
            follow_redirects=False,
        )
        assert response.status_code == 422
        body = response.json()
        assert "detail" in body
        assert len(body["detail"]) == 1
        detail = body["detail"][0]
        assert detail["type"] == "string_type"
        assert detail["loc"] == ["missions", "fake_source", "filter", 0]
        assert detail["msg"] == "Input should be a valid string"

    def test_source_name_json_string_is_parsed(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={
                "position": ["m101"],
                "size": "4",
                "fake_source": '{"survey": ["c"], "filter": ["a"]}',
            },
            follow_redirects=False,
        )
        assert response.status_code == 303
        job = _job_uws(api.redis, _created_job_id(response))
        assert job["parameters"]["fake_source"] == {"survey": ["c"], "filter": ["a"]}

    def test_missions_json_string_is_parsed(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={
                "position": ["m101"],
                "size": "4",
                "missions": '{"fake_source": {"survey": ["c"]}}',
            },
            follow_redirects=False,
        )
        assert response.status_code == 303
        job = _job_uws(api.redis, _created_job_id(response))
        assert job["parameters"]["fake_source"] == {"survey": ["c"]}

    def test_invalid_missions_json_is_rejected(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={"position": ["m101"], "size": "4", "missions": "not-json"},
            follow_redirects=False,
        )
        assert response.status_code == 422
        assert "invalid_json" in response.text

    def test_empty_source_json_string_creates_empty_params(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={"position": ["m101"], "size": "4", "fake_source": ""},
            follow_redirects=False,
        )
        assert response.status_code == 303
        job_id = _created_job_id(response)
        job = _job_uws(api.redis, job_id)
        assert job["parameters"]["fake_source"] == {}

        status_response = api.client.get(f"/api/v0/cutouts/async/{job_id}")
        assert status_response.status_code == 200
        params = _params_by_id(_xml(status_response.text))
        assert None in params["fake_source"]

    def test_missing_mission_is_rejected(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={"position": ["m101"], "size": "4"},
            follow_redirects=False,
        )
        assert response.status_code == 422
        assert response.json()["detail"] == "At least one mission must be specified"

    def test_async_rectangular_angular_size(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={"position": ["m101"], "size": "60", "size_y": "30", "units": "s", "fake_source": '{"filter": ["a"]}'},
            follow_redirects=False,
        )
        assert response.status_code == 303
        params = _job_uws(api.redis, _created_job_id(response))["parameters"]
        assert (params["size"], params["size_y"], params["units"]) == (60, 30, "s")

    def test_async_invalid_size_units_rejected(self, api):
        response = api.client.post(
            "/api/v0/cutouts/async",
            data={"position": ["m101"], "size": "60", "units": "parsec", "fake_source": '{"filter": ["a"]}'},
            follow_redirects=False,
        )
        assert response.status_code == 422

    def test_extra_filename_params_are_forwarded(self, api):
        response = api.client.post(
            "/api/v0/filenames/fake_source",
            data={
                "position": ["m101"],
                "size": "4",
                "filters": "a",
                "extra_param": "value",
            },
        )
        assert response.status_code == 200
        call = api.source.filename_calls[-1]
        assert call["size"] == "4"
        assert call["filters"] == "a"
        assert call["extra_param"] == "value"


class TestAsyncUWS:
    def test_request_job(self, api):
        response = api.client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        assert response.status_code == 303
        job_id = _created_job_id(response)

        api.schedule_job.apply_async.assert_called_once_with(
            task_id=f"schedule_job-{job_id}",
            kwargs={"job_id": job_id},
        )
        job = _job_uws(api.redis, job_id)
        assert job["run_id"] == "test-run-id"
        assert job["parameters"]["size"] == 256
        assert job["parameters"]["size_y"] == 256
        assert job["parameters"]["units"] == "px"
        assert job["parameters"]["generate_science"] is True
        assert job["parameters"]["generate_preview"] is True
        assert job["parameters"]["fake_source"]["stack_file"] == "data"
        assert job["parameters"]["fake_source"]["survey"] == ["s"]
        assert job["parameters"]["fake_source"]["filter"] == ["a", "b"]
        assert job["parameters"]["position_count"] == len(_POSITIONS)
        assert api.redis.lrange(RedisKeys(job_id).positions, 0, -1) == _POSITIONS

    def test_request_job_enqueues_off_loop(self, api, monkeypatch):
        recorded = _offloaded_funcs(monkeypatch)
        response = api.client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        assert response.status_code == 303
        assert api.schedule_job.apply_async in recorded

    def test_job_list_redirects_without_last(self, client):
        response = client.get("/api/v0/cutouts/async", follow_redirects=False)
        assert response.status_code == 303
        assert response.headers["location"].endswith("/api/v0/cutouts/async?last=100")

    def test_job_list_empty(self, client):
        response = client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        assert "xml" in response.headers["content-type"]
        root = _xml(response.text)
        assert _xml_local(root.tag) == "jobs"
        assert _job_ids_from_list(root) == []

    def test_job_list_includes_created_job(self, client):
        created = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        job_id = _created_job_id(created)
        response = client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        root = _xml(response.text)
        assert job_id in _job_ids_from_list(root)

    def test_job_list_excludes_archived_unless_requested(self, api, client):
        active = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        active_id = _created_job_id(active)

        archived = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        archived_id = _created_job_id(archived)
        api.redis.json().set(RedisKeys(archived_id).uws, "$.phase", ExecutionPhase.ARCHIVED)

        response = client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        job_ids = _job_ids_from_list(_xml(response.text))
        assert active_id in job_ids
        assert archived_id not in job_ids

        response = client.get("/api/v0/cutouts/async", params={"last": 100, "phase": "ARCHIVED"})
        assert response.status_code == 200
        job_ids = _job_ids_from_list(_xml(response.text))
        assert job_ids == [archived_id]

        response = client.get("/api/v0/cutouts/async", params={"last": 100, "phase": "PENDING"})
        assert response.status_code == 200
        job_ids = _job_ids_from_list(_xml(response.text))
        assert job_ids == [active_id]

    def test_job_list_filters_by_phase(self, api, client):
        pending = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        pending_id = _created_job_id(pending)

        executing = client.post("/api/v0/cutouts/async", data=_ASYNC_JOB_FORM, follow_redirects=False)
        executing_id = _created_job_id(executing)
        api.redis.json().set(RedisKeys(executing_id).uws, "$.phase", ExecutionPhase.EXECUTING)

        response = client.get("/api/v0/cutouts/async", params={"last": 100, "phase": "EXECUTING"})
        assert response.status_code == 200
        assert _job_ids_from_list(_xml(response.text)) == [executing_id]

        response = client.get("/api/v0/cutouts/async", params={"last": 100, "phase": "PENDING"})
        assert response.status_code == 200
        assert _job_ids_from_list(_xml(response.text)) == [pending_id]

        response = client.get("/api/v0/cutouts/async", params={"last": 100, "phase": "QUEUED"})
        assert response.status_code == 200
        assert _job_ids_from_list(_xml(response.text)) == []

    def test_invalid_form(self, client):
        response = client.post("/api/v0/cutouts/async", data={"RUNID": "x"}, follow_redirects=False)
        assert response.status_code == 422


class TestJobOwnership:
    def test_owner_id_from_principal(self):
        assert _owner_id_from_principal(None) is None
        assert _owner_id_from_principal(Principal(identity="anon-ip", is_anonymous=True)) is None
        assert _owner_id_from_principal(Principal(identity="owner-a")) == "owner-a"

    def test_authenticated_job_stores_owner_id(self, api):
        with _as_principal(Principal(identity="owner-a")):
            job_id = _submit_job(api.client)
            response = api.client.get(f"/api/v0/cutouts/async/{job_id}/owner")

        assert _job_uws(api.redis, job_id)["owner_id"] == "owner-a"
        assert response.status_code == 200
        assert response.json() == "owner-a"

    def test_anonymous_job_has_no_owner(self, api):
        with _as_principal(Principal(identity="anon-ip", is_anonymous=True)):
            job_id = _submit_job(api.client)

        assert "owner_id" not in _job_uws(api.redis, job_id)

    def test_job_list_is_scoped_to_owner(self, api):
        with _as_principal(Principal(identity="anon-a", is_anonymous=True)):
            anon_a = _submit_job(api.client)
        with _as_principal(Principal(identity="anon-b", is_anonymous=True)):
            anon_b = _submit_job(api.client)
        with _as_principal(Principal(identity="owner-a")):
            owned_a = _submit_job(api.client)
        with _as_principal(Principal(identity="owner-b")):
            owned_b = _submit_job(api.client)

        with _as_principal(Principal(identity="anon-a", is_anonymous=True)):
            response = api.client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        assert set(_job_ids_from_list(_xml(response.text))) == {anon_a, anon_b}

        with _as_principal(Principal(identity="owner-a")):
            response = api.client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        assert _job_ids_from_list(_xml(response.text)) == [owned_a]

        with _as_principal(Principal(identity="owner-b")):
            response = api.client.get("/api/v0/cutouts/async", params={"last": 100})
        assert response.status_code == 200
        assert _job_ids_from_list(_xml(response.text)) == [owned_b]

    def test_job_fetch_is_scoped_to_owner(self, api):
        with _as_principal(Principal(identity="anon-a", is_anonymous=True)):
            anon_job = _submit_job(api.client)
        with _as_principal(Principal(identity="owner-a")):
            owned_a = _submit_job(api.client)
        with _as_principal(Principal(identity="owner-b")):
            owned_b = _submit_job(api.client)

        with _as_principal(Principal(identity="anon-a", is_anonymous=True)):
            assert api.client.get(f"/api/v0/cutouts/async/{anon_job}").status_code == 200
            assert api.client.get(f"/api/v0/cutouts/async/{owned_a}").status_code == 404
            assert api.client.get(f"/api/v0/cutouts/async/{owned_b}").status_code == 404

        with _as_principal(Principal(identity="owner-a")):
            assert api.client.get(f"/api/v0/cutouts/async/{owned_a}").status_code == 200
            assert api.client.get(f"/api/v0/cutouts/async/{owned_b}").status_code == 404
            assert api.client.get(f"/api/v0/cutouts/async/{anon_job}").status_code == 404

        with _as_principal(Principal(identity="owner-b")):
            assert api.client.get(f"/api/v0/cutouts/async/{owned_b}").status_code == 200
            assert api.client.get(f"/api/v0/cutouts/async/{owned_a}").status_code == 404
            assert api.client.get(f"/api/v0/cutouts/async/{anon_job}").status_code == 404


class TestJobSpecific:
    def test_status(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}")
        assert response.status_code == 200
        assert "xml" in response.headers["content-type"]
        root = _xml(response.text)
        assert _xml_text(root, "jobId") == job_id
        assert _xml_text(root, "phase") == "PENDING"
        assert _xml_text(root, "runId") == "test-run-id"

    def test_unknown_job(self, client):
        response = client.get("/api/v0/cutouts/async/doesnotexist")
        assert response.status_code == 404

    def test_results_summary(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/results/summary")
        assert response.status_code == 200
        assert response.json() == _ZERO_RESULT_STATUS

    def test_results_summary_counts(self, api, client, job_id):
        _set_job_result_counts(
            api.redis,
            job_id,
            pending=1,
            executing=1,
            completed=3,
            failed=1,
            total=5,
        )
        response = client.get(f"/api/v0/cutouts/async/{job_id}/results/summary")
        assert response.status_code == 200
        assert response.json() == {
            "pending_jobs": 1,
            "queued_jobs": 0,
            "executing_jobs": 1,
            "completed_jobs": 3,
            "skipped_jobs": 0,
            "failed_jobs": 1,
            "total_jobs": 5,
        }

    def test_phase(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/phase")
        assert response.status_code == 200
        assert "PENDING" in response.text

    def test_phase_executing(self, api, client, job_id):
        api.redis.json().set(RedisKeys(job_id).uws, "$.phase", ExecutionPhase.EXECUTING)
        response = client.get(f"/api/v0/cutouts/async/{job_id}/phase")
        assert response.status_code == 200
        assert "EXECUTING" in response.text

    def test_execution_duration(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/executionduration")
        assert response.status_code == 200
        assert response.json() == 0

    def test_destruction(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/destruction")
        assert response.status_code == 200
        destruction = response.json()
        assert isinstance(destruction, str)
        destruction_ts = UTCTimestamp.fromisoformat(destruction).timestamp()
        now = time.time()
        assert CONFIG.async_ttl - 60 <= destruction_ts - now <= CONFIG.async_ttl + 60

    def test_error(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/error")
        assert response.status_code == 200
        assert response.json() is None

    def test_quote(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/quote")
        assert response.status_code == 200
        assert response.json() == ""

    def test_results(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/results")
        assert response.status_code == 200
        assert "xml" in response.headers["content-type"]
        hrefs = _result_hrefs(_xml(response.text))
        assert hrefs["summary"] == f"/api/v0/cutouts/async/{job_id}/results/summary"
        assert hrefs["cutouts"] == f"/api/v0/cutouts/async/{job_id}/results/cutouts"

    def test_parameters(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/parameters")
        assert response.status_code == 200
        assert "xml" in response.headers["content-type"]
        params = _params_by_id(_xml(response.text))
        assert params["size"] == ["256.0"]
        assert params["size_y"] == ["256.0"]
        assert params["units"] == ["px"]
        assert params["fake_source.filter"] == ["a", "b"]
        assert params["fake_source.survey"] == ["s"]
        assert params["fake_source.stack_file"] == ["data"]
        assert params["position"][0].endswith(f"/api/v0/cutouts/async/{job_id}/parameters/position")

    def test_owner(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/owner")
        assert response.status_code == 200
        assert response.json() is None

    def test_results_cutouts(self, client, job_id, tmp_path, monkeypatch):
        monkeypatch.setattr(CONFIG.storage, "prefix", str(tmp_path))
        rows = [
            CutoutResponse(
                mission="fake_source",
                position=TargetPosition(float(i), float(i + 1)),
                size_px=(256, 256),
                science=f"cutouts/a{i}.fits",
                preview=f"cutouts/a{i}.jpg",
            )
            for i in range(3)
        ]
        CutoutResults(job_id).add_results(rows, batch_num=0)

        response = client.get(
            f"/api/v0/cutouts/async/{job_id}/results/cutouts",
            params={"output_format": "json", "page": 0, "limit": 2},
        )
        assert response.status_code == 200
        body = response.json()
        assert len(body["results"]) == 2
        assert body["results"][0]["science"] == "cutouts/a0.fits"
        assert body["results"][0]["preview"] == "cutouts/a0.jpg"
        assert body["results"][0]["mission"] == "fake_source"
        assert body["metadata"]["totalItems"] == 3
        assert body["metadata"]["totalPages"] == 2
        assert body["metadata"]["page"] == 0
        assert body["metadata"]["limit"] == 2
        assert "next" in body["links"]

    def test_results_cutouts_offloaded(self, client, job_id, tmp_path, monkeypatch):
        monkeypatch.setattr(CONFIG.storage, "prefix", str(tmp_path))
        rows = [
            CutoutResponse(
                mission="fake_source",
                position=TargetPosition(float(i), float(i + 1)),
                size_px=(256, 256),
                science=f"cutouts/a{i}.fits",
                preview=f"cutouts/a{i}.jpg",
            )
            for i in range(3)
        ]
        CutoutResults(job_id).add_results(rows, batch_num=0)
        recorded = _offloaded_funcs(monkeypatch)
        response = client.get(
            f"/api/v0/cutouts/async/{job_id}/results/cutouts",
            params={"output_format": "json", "page": 0, "limit": 2},
        )
        assert response.status_code == 200
        assert "render_cutout_results" in _offloaded_names(recorded)

    def test_invalid_output_format(self, client, job_id):
        response = client.get(
            f"/api/v0/cutouts/async/{job_id}/results/cutouts",
            params={"output_format": "nope"},
        )
        assert response.status_code == 400

    def test_parameters_positions(self, client, job_id):
        response = client.get(f"/api/v0/cutouts/async/{job_id}/parameters/position")
        assert response.status_code == 200
        body = response.json()
        assert body["positions"] == _POSITIONS
        assert body["metadata"]["totalItems"] == len(_POSITIONS)
