"""Tests for Celery task helpers."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import astrocut.exceptions
import pytest
from celery import Celery
from celery.backends.base import Backend
from vo_models.uws.types import ErrorType, ExecutionPhase

from fornax_cutouts.config import CONFIG
from fornax_cutouts.constants import CUTOUTS_QUEUE, LARGE_CUTOUTS_QUEUE
from fornax_cutouts.jobs.redis import (
    TOTAL_PENDING_LARGE_CUTOUTS_KEY,
    TOTAL_PENDING_SMALL_CUTOUTS_KEY,
    AsyncRedisCutoutJob,
    RedisKeys,
    SyncRedisCutoutJob,
)
from fornax_cutouts.jobs.tasks import batch_cutouts, batch_watchdog, execute_color_preview, execute_cutout, schedule_job
from fornax_cutouts.models.base import TargetPosition
from fornax_cutouts.models.cutouts import FilenameLookupResponse, FilenameWithMetadata
from fornax_cutouts.sources import AbstractMissionSource, MissionMetadata, cutout_registry
from fornax_cutouts.utils.exceptions import SourceFileResolutionException, UnsupportedParameterError
from fornax_cutouts.utils.units import SizeSpec
from tests.jobs.helpers import descriptor


def _store_batch_descriptors(sync_redis, job_id: str, batch_num: int, descriptors: list[dict]) -> None:
    keys = RedisKeys(job_id)
    sync_redis.set(keys.batch_descriptors(batch_num), json.dumps(descriptors))


@patch("fornax_cutouts.jobs.tasks.write_results")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
class TestBatchWatchdog:
    def test_noop_when_batch_has_no_outstanding_tasks(self, mock_redis_factory, mock_write_results, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        job.reset_batch_outstanding(1)

        batch_watchdog.run(job_id=job_id, batch_num=1, expected_count=2)

        mock_write_results.apply_async.assert_not_called()

    def test_requeues_queued_stranded_tasks(self, mock_redis_factory, mock_write_results, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits"), descriptor(job_id, "c.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.delete(keys.batch_started(1))
        sync_redis.set(keys.batch_outstanding(1), 2)
        sync_redis.set(keys.queued_task_count, 2)
        sync_redis.hset(keys.batch_results(1), "0", '{"mission": "test"}')

        batch_watchdog.run(job_id=job_id, batch_num=1, expected_count=3)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_small_tasks, 0, -1)]
        assert pending == [descriptors[1], descriptors[2]]
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_SMALL_CUTOUTS_KEY)) == 2
        assert SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id).get_batch_outstanding(1) == 0
        mock_write_results.apply_async.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 1},
            task_id=f"write_results-{job_id}-1",
        )

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_requeues_started_stranded_tasks(
        self, mock_revoke, mock_redis_factory, mock_write_results, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.batch_outstanding(1), 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.hset(keys.batch_results(1), "0", '{"mission": "test"}')
        sync_redis.hset(keys.batch_started(1), "1", "1")

        batch_watchdog.run(job_id=job_id, batch_num=1, expected_count=2)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_small_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_SMALL_CUTOUTS_KEY)) == 1
        assert SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id).get_batch_outstanding(1) == 0
        mock_revoke.assert_called_once_with(f"execute_cutout-{job_id}-1-1", terminate=True)
        mock_write_results.apply_async.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 1},
            task_id=f"write_results-{job_id}-1",
        )

    def test_requeues_large_stranded_tasks(self, mock_redis_factory, mock_write_results, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [
            descriptor(job_id, "a.fits") | {"queue": LARGE_CUTOUTS_QUEUE},
            descriptor(job_id, "b.fits") | {"queue": LARGE_CUTOUTS_QUEUE},
        ]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.delete(keys.batch_started(1))
        sync_redis.set(keys.batch_outstanding(1), 1)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.hset(keys.batch_results(1), "0", '{"mission": "test"}')

        batch_watchdog.run(job_id=job_id, batch_num=1, expected_count=2)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_large_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert sync_redis.llen(keys.pending_small_tasks) == 0
        assert int(sync_redis.get(TOTAL_PENDING_LARGE_CUTOUTS_KEY)) == 1
        mock_write_results.apply_async.assert_called_once()


class _UnsupportedFilterSource(AbstractMissionSource):
    metadata = MissionMetadata(name="unsupported", pixel_size=1.0, max_cutout_size=1000, filter=["g"], survey=[])

    def get_filenames(self, position, filter=None, **kwargs):
        raise UnsupportedParameterError("filter", reason="'g' is not available", mission="unsupported")


class _SupportedSource(AbstractMissionSource):
    metadata = MissionMetadata(name="supported", pixel_size=1.0, max_cutout_size=1000, filter=["r"], survey=[])

    def get_filenames(self, position, filter=None, **kwargs):
        return [
            FilenameLookupResponse(
                mission="supported",
                target=target,
                filenames=[FilenameWithMetadata(filename="supported.fits")],
            )
            for target in position
        ]


@pytest.fixture
def unsupported_source():
    snapshot = dict(cutout_registry._SOURCES)
    cutout_registry._SOURCES["unsupported"] = _UnsupportedFilterSource()
    cutout_registry._SOURCES["supported"] = _SupportedSource()
    yield
    cutout_registry._SOURCES.clear()
    cutout_registry._SOURCES.update(snapshot)


@pytest.fixture
async def unsupported_job_id(async_redis):
    job_id = "unsupported1"
    job = AsyncRedisCutoutJob(redis_client=async_redis, job_id=job_id)
    await job.create_job(
        parameters={"position": ["10.0, 20.0"], "size": 256, "unsupported": {"filter": ["g"]}},
    )
    return job_id


@patch("fornax_cutouts.jobs.tasks.batch_cutouts")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_schedule_job_fails_when_every_mission_has_unsupported_parameter(
    mock_redis_factory, mock_batch_cutouts, sync_redis, unsupported_source, unsupported_job_id
):
    mock_redis_factory.return_value = sync_redis

    schedule_job.run(job_id=unsupported_job_id)

    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=unsupported_job_id)
    assert job.get_job_phase() == ExecutionPhase.ERROR
    error_summary = sync_redis.json().get(RedisKeys(unsupported_job_id).uws, "$.error_summary")[0]
    assert error_summary["message"] == (
        "Parameter 'filter' is not supported by mission 'unsupported': 'g' is not available"
    )
    assert error_summary["type"] == ErrorType.FATAL
    keys = RedisKeys(unsupported_job_id)
    assert sync_redis.llen(keys.pending_small_tasks) == 0
    assert sync_redis.llen(keys.pending_large_tasks) == 0
    mock_batch_cutouts.apply_async.assert_not_called()


def _execute_cutout_kwargs(*, batch_num: int) -> dict:
    return {
        "job_id": "job-123",
        "source_file": "s3://bucket/image.asdf",
        "target": TargetPosition(ra=81.683, dec=-69.9597),
        "size": SizeSpec(x=240, units="px"),
        "output_dir": "/tmp/out",
        "mission": "roman",
        "batch_num": batch_num,
        "increment_id": 0,
    }


@patch("fornax_cutouts.jobs.tasks.generate_cutout")
class TestExecuteCutoutErrorHandling:
    def test_sync_invalid_query_returns_none(self, mock_generate):
        mock_generate.side_effect = astrocut.exceptions.InvalidQueryError("Cutout contains no data")

        result = execute_cutout.run(**_execute_cutout_kwargs(batch_num=0))

        assert result is None

    def test_sync_source_resolution_error_reraises(self, mock_generate):
        mock_generate.side_effect = SourceFileResolutionException("s3://bucket/image.asdf")

        with pytest.raises(SourceFileResolutionException):
            execute_cutout.run(**_execute_cutout_kwargs(batch_num=0))

    def test_sync_unexpected_error_reraises(self, mock_generate):
        mock_generate.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            execute_cutout.run(**_execute_cutout_kwargs(batch_num=0))

    @patch("fornax_cutouts.jobs.tasks.redis_client_factory")
    @patch("fornax_cutouts.jobs.tasks.SyncRedisCutoutJob")
    def test_async_invalid_query_skips_and_returns_none(self, mock_job_cls, _mock_redis, mock_generate):
        mock_job = MagicMock()
        mock_job.skip_task.return_value = 1
        mock_job_cls.return_value = mock_job
        mock_generate.side_effect = astrocut.exceptions.InvalidQueryError("Cutout contains no data")

        result = execute_cutout.run(**_execute_cutout_kwargs(batch_num=1))

        assert result is None
        mock_job.skip_task.assert_called_once_with(1, 0)

    @patch("fornax_cutouts.jobs.tasks.redis_client_factory")
    @patch("fornax_cutouts.jobs.tasks.SyncRedisCutoutJob")
    def test_async_source_resolution_error_fails_and_returns_none(self, mock_job_cls, _mock_redis, mock_generate):
        mock_job = MagicMock()
        mock_job.fail_task.return_value = 1
        mock_job_cls.return_value = mock_job
        mock_generate.side_effect = SourceFileResolutionException("s3://bucket/image.asdf")

        result = execute_cutout.run(**_execute_cutout_kwargs(batch_num=1))

        assert result is None
        mock_job.fail_task.assert_called_once()

    @patch("fornax_cutouts.jobs.tasks.redis_client_factory")
    @patch("fornax_cutouts.jobs.tasks.SyncRedisCutoutJob")
    def test_async_unexpected_error_fails_and_returns_none(self, mock_job_cls, _mock_redis, mock_generate):
        mock_job = MagicMock()
        mock_job.fail_task.return_value = 1
        mock_job_cls.return_value = mock_job
        mock_generate.side_effect = RuntimeError("boom")

        result = execute_cutout.run(**_execute_cutout_kwargs(batch_num=1))

        assert result is None
        mock_job.fail_task.assert_called_once()


@patch("fornax_cutouts.jobs.tasks.generate_color_preview")
class TestExecuteColorPreviewErrorHandling:
    def test_invalid_query_returns_none(self, mock_generate):
        mock_generate.side_effect = astrocut.exceptions.InvalidQueryError("Cutout contains no data")

        result = execute_color_preview.run(
            red="s3://bucket/r.fits",
            green="s3://bucket/g.fits",
            blue="s3://bucket/b.fits",
            target=TargetPosition(ra=81.683, dec=-69.9597),
            size=SizeSpec(x=240, units="px"),
            output_dir="/tmp/out",
        )

        assert result is None

    def test_unexpected_error_reraises(self, mock_generate):
        mock_generate.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            execute_color_preview.run(
                red="s3://bucket/r.fits",
                green="s3://bucket/g.fits",
                blue="s3://bucket/b.fits",
                target=TargetPosition(ra=81.683, dec=-69.9597),
                size=SizeSpec(x=240, units="px"),
                output_dir="/tmp/out",
            )


def test_source_file_resolution_exception_celery_roundtrip():
    backend = Backend(app=Celery("test"))
    exc = SourceFileResolutionException("s3://bucket/missing.fits")

    meta = backend.prepare_exception(exc)
    reconstructed = backend.exception_to_python(meta)

    assert isinstance(reconstructed, SourceFileResolutionException)
    assert reconstructed.source_file == "s3://bucket/missing.fits"
    assert str(reconstructed) == "Source file s3://bucket/missing.fits could not be resolved"


@pytest.fixture
async def mixed_job_id(async_redis):
    job_id = "mixed1"
    job = AsyncRedisCutoutJob(redis_client=async_redis, job_id=job_id)
    await job.create_job(
        parameters={
            "position": ["10.0, 20.0"],
            "size": 256,
            "unsupported": {"filter": ["g"]},
            "supported": {"filter": ["r"]},
        },
    )
    return job_id


@patch("fornax_cutouts.jobs.tasks.batch_cutouts")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_schedule_job_drops_mission_with_unsupported_parameter(
    mock_redis_factory, mock_batch_cutouts, sync_redis, unsupported_source, mixed_job_id
):
    mock_redis_factory.return_value = sync_redis

    schedule_job.run(job_id=mixed_job_id)

    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=mixed_job_id)
    assert job.get_job_phase() != ExecutionPhase.ERROR
    pending = [json.loads(raw) for raw in sync_redis.lrange(RedisKeys(mixed_job_id).pending_small_tasks, 0, -1)]
    assert [task["mission"] for task in pending] == ["supported"]
    mock_batch_cutouts.apply_async.assert_called_once()


@patch("fornax_cutouts.jobs.tasks.batch_cutouts")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_schedule_job_splits_large_cutouts_onto_large_pending_queue(
    mock_redis_factory, mock_batch_cutouts, sync_redis, unsupported_source, mixed_job_id, monkeypatch
):
    mock_redis_factory.return_value = sync_redis
    monkeypatch.setattr(CONFIG.cutout, "large_pixel_area", 1)

    schedule_job.run(job_id=mixed_job_id)

    keys = RedisKeys(mixed_job_id)
    pending_large = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_large_tasks, 0, -1)]
    assert [task["mission"] for task in pending_large] == ["supported"]
    assert sync_redis.llen(keys.pending_small_tasks) == 0
    mock_batch_cutouts.apply_async.assert_called_once()


@patch("fornax_cutouts.jobs.tasks.batch_watchdog")
@patch("fornax_cutouts.jobs.tasks.execute_cutout")
@patch("fornax_cutouts.jobs.tasks.cutout_workers_available", return_value=(1, 1))
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_batch_cutouts_dispatches_small_and_large_queues(
    mock_redis_factory,
    _mock_workers,
    mock_execute_cutout,
    mock_watchdog,
    sync_redis,
    job_id,
):
    mock_redis_factory.return_value = sync_redis
    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
    job.push_pending_tasks(
        [descriptor(job_id, "small.fits") | {"mission": "test", "output_dir": "/tmp/out"}],
        [descriptor(job_id, "large.fits") | {"mission": "test", "output_dir": "/tmp/out"}],
    )

    batch_cutouts.run(job_id=job_id, batch_num=1)

    queues = [call.kwargs["queue"] for call in mock_execute_cutout.apply_async.call_args_list]
    assert queues == [CUTOUTS_QUEUE, LARGE_CUTOUTS_QUEUE]
    mock_watchdog.apply_async.assert_called_once()


@patch("fornax_cutouts.jobs.tasks.cutout_workers_available", return_value=(0, 0))
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_batch_cutouts_retries_when_no_capacity(mock_redis_factory, _mock_workers, sync_redis, job_id):
    mock_redis_factory.return_value = sync_redis
    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
    job.push_pending_tasks([descriptor(job_id, "small.fits")])

    with pytest.raises(Exception) as exc_info:
        batch_cutouts.run(job_id=job_id, batch_num=1)

    assert exc_info.value.__class__.__name__ == "Retry"
    assert job.get_job_phase() != ExecutionPhase.ERROR
    assert sync_redis.llen(RedisKeys(job_id).pending_small_tasks) == 1


@patch("fornax_cutouts.jobs.tasks.cutout_workers_available", return_value=(0, 0))
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_batch_cutouts_retries_until_configured_max(mock_redis_factory, _mock_workers, sync_redis, job_id):
    mock_redis_factory.return_value = sync_redis
    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
    job.push_pending_tasks([descriptor(job_id, "small.fits")])
    batch_cutouts.push_request(retries=CONFIG.worker.batch_cutouts_max_retries - 1)
    try:
        with pytest.raises(Exception) as exc_info:
            batch_cutouts.run(job_id=job_id, batch_num=1)
    finally:
        batch_cutouts.pop_request()

    assert exc_info.value.__class__.__name__ == "Retry"
    assert job.get_job_phase() != ExecutionPhase.ERROR
    assert sync_redis.llen(RedisKeys(job_id).pending_small_tasks) == 1


@patch("fornax_cutouts.jobs.tasks.cutout_workers_available", return_value=(0, 0))
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
def test_batch_cutouts_fails_job_after_max_capacity_retries(mock_redis_factory, _mock_workers, sync_redis, job_id):
    mock_redis_factory.return_value = sync_redis
    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
    job.push_pending_tasks([descriptor(job_id, "small.fits")])
    batch_cutouts.push_request(retries=CONFIG.worker.batch_cutouts_max_retries)
    try:
        batch_cutouts.run(job_id=job_id, batch_num=1)
    finally:
        batch_cutouts.pop_request()

    assert job.get_job_phase() == ExecutionPhase.ERROR
    error_summary = sync_redis.json().get(RedisKeys(job_id).uws, "$.error_summary")[0]
    assert error_summary["type"] == ErrorType.TRANSIENT
    assert sync_redis.llen(RedisKeys(job_id).pending_small_tasks) == 0
