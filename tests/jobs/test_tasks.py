"""Tests for Celery task helpers."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, Mock, patch

import astrocut.exceptions
import pytest
from celery import Celery
from celery.backends.base import Backend
from vo_models.uws.types import ErrorType, ExecutionPhase

from fornax_cutouts.config import CONFIG
from fornax_cutouts.jobs.redis import TOTAL_PENDING_TASKS_KEY, AsyncRedisCutoutJob, RedisKeys, SyncRedisCutoutJob
from fornax_cutouts.jobs.tasks import (
    HIGH_MEM_QUEUE,
    batch_cutouts,
    batch_watchdog,
    cutout_queue_for_size,
    execute_color_preview,
    execute_cutout,
    schedule_job,
    write_results,
)
from fornax_cutouts.models.base import TargetPosition
from fornax_cutouts.models.cutouts import CutoutResponse, FilenameLookupResponse, FilenameWithMetadata
from fornax_cutouts.sources import AbstractMissionSource, MissionMetadata, cutout_registry
from fornax_cutouts.utils.exceptions import SourceFileResolutionException, UnsupportedParameterError
from fornax_cutouts.utils.units import SizeSpec
from tests.jobs.helpers import descriptor


@pytest.fixture
def registered_ps1():
    source = Mock()
    source.metadata.pixel_size = 0.25
    cutout_registry._SOURCES["ps1"] = source
    if hasattr(cutout_registry, "_VALID_SOURCES"):
        del cutout_registry._VALID_SOURCES
    yield source
    cutout_registry._SOURCES.pop("ps1", None)
    if hasattr(cutout_registry, "_VALID_SOURCES"):
        del cutout_registry._VALID_SOURCES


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

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_enqueues_write_results_without_requeueing(
        self, mock_revoke, mock_redis_factory, mock_write_results, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits"), descriptor(job_id, "c.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.batch_outstanding(1), 2)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.hset(keys.batch_results(1), "0", '{"mission": "test"}')
        sync_redis.hset(keys.batch_started(1), "1", "1")

        batch_watchdog.run(job_id=job_id, batch_num=1, expected_count=3)

        assert sync_redis.lrange(keys.pending_tasks, 0, -1) == []
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 1
        assert SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id).get_batch_outstanding(1) == 2
        mock_revoke.assert_not_called()
        mock_write_results.apply_async.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 1},
            task_id=f"write_results-{job_id}-1",
        )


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
    assert sync_redis.llen(RedisKeys(unsupported_job_id).pending_tasks) == 0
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
        mock_job.batch_result_hexists.return_value = False
        mock_job.start_task.return_value = 1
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
        mock_job.batch_result_hexists.return_value = False
        mock_job.start_task.return_value = 1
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
        mock_job.batch_result_hexists.return_value = False
        mock_job.start_task.return_value = 1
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
    pending = [json.loads(raw) for raw in sync_redis.lrange(RedisKeys(mixed_job_id).pending_tasks, 0, -1)]
    assert [task["mission"] for task in pending] == ["supported"]
    mock_batch_cutouts.apply_async.assert_called_once()


class TestCutoutQueueForSize:
    def test_pixel_threshold_uses_longest_side(self, registered_ps1):
        small = SizeSpec(x=100, y=100, units="px")
        wide = SizeSpec(x=2000, y=10, units="px")
        assert cutout_queue_for_size(small, mission="ps1") == "cutouts"
        assert cutout_queue_for_size(wide, mission="ps1") == HIGH_MEM_QUEUE

    @patch("fornax_cutouts.jobs.tasks.cutout_registry.get_mission")
    def test_angular_size_uses_mission_plate_scale(self, mock_get_mission):
        mock_get_mission.return_value.metadata.pixel_size = 0.25
        # 600 arcsec / 0.25 arcsec/px = 2400 px
        size = SizeSpec(x=600, y=600, units="s")
        assert cutout_queue_for_size(size, mission="ps1") == HIGH_MEM_QUEUE

    def test_angular_size_without_plate_scale_uses_high_mem(self):
        size = SizeSpec(x=10, y=10, units="s")
        assert cutout_queue_for_size(size, mission="sync") == HIGH_MEM_QUEUE


@patch("fornax_cutouts.jobs.tasks.execute_cutout.apply_async")
@patch("fornax_cutouts.jobs.tasks.batch_watchdog.apply_async")
@patch("fornax_cutouts.jobs.tasks.get_pool_size_for_queue", return_value=1)
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
class TestBatchCutoutRouting:
    def test_large_cutouts_go_to_high_mem(
        self,
        mock_redis_factory,
        _pool_size,
        _watchdog,
        mock_execute,
        sync_redis,
        job_id,
        registered_ps1,
    ):
        mock_redis_factory.return_value = sync_redis
        small = descriptor(job_id, "small.fits")
        small["mission"] = "ps1"
        small["output_dir"] = "/tmp/small"
        large = descriptor(job_id, "large.fits")
        large["mission"] = "ps1"
        large["output_dir"] = "/tmp/large"
        large["size"] = {"x": 5570, "y": 5570, "units": "px"}
        SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id).push_pending_tasks([small, large])

        batch_cutouts.run(job_id=job_id, batch_num=1)

        queues = [call.kwargs["queue"] for call in mock_execute.call_args_list]
        assert queues == ["cutouts", HIGH_MEM_QUEUE]


@patch("fornax_cutouts.jobs.tasks.batch_cutouts.apply_async")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
class TestWriteResultsCompletion:
    def test_queues_next_batch_only_when_pending_remain(self, mock_redis_factory, mock_batch, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.rpush(keys.pending_tasks, json.dumps(descriptor(job_id, "b.fits")))
        sync_redis.hset(keys.batch_results(1), "0", "null")

        write_results.run(job_id=job_id, batch_num=1)

        mock_batch.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 2},
            task_id=f"batch_cutouts-{job_id}-2",
        )

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_requeues_inflight_tasks_missing_from_results(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.hset(keys.batch_started(1), "1", "1")

        write_results.run(job_id=job_id, batch_num=1)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_TASKS_KEY)) == 1
        mock_revoke.assert_called_once_with(f"execute_cutout-{job_id}-1-1", terminate=True)
        mock_batch.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 2},
            task_id=f"batch_cutouts-{job_id}-2",
        )

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_requeues_queued_tasks_missing_from_results(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")

        write_results.run(job_id=job_id, batch_num=1)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        mock_revoke.assert_called_once_with(f"execute_cutout-{job_id}-1-1", terminate=True)
        mock_batch.assert_called_once()

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_requeues_stranded_tasks_when_nothing_is_in_flight(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")

        write_results.run(job_id=job_id, batch_num=1)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        mock_revoke.assert_called_once_with(f"execute_cutout-{job_id}-1-1", terminate=True)
        mock_batch.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 2},
            task_id=f"batch_cutouts-{job_id}-2",
        )

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_does_not_requeue_results_that_arrived(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 1)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")

        write_results.run(job_id=job_id, batch_num=1)

        assert sync_redis.lrange(keys.pending_tasks, 0, -1) == []
        mock_revoke.assert_not_called()
        mock_batch.assert_not_called()

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_late_finish_during_parquet_write_is_not_double_counted(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.batch_outstanding(1), 2)
        sync_redis.set(keys.queued_task_count, 2)
        sync_redis.set(keys.current_batch_num, 1)
        payload = CutoutResponse(mission="ps1", position=(10.0, 20.0), size_px=(5, 5)).model_dump_json()
        job.start_task(1, 0)
        job.start_task(1, 1)
        job.complete_task(1, 0, payload)

        def finish_late(*args, **kwargs):
            # Stands in for the in-flight cutout finishing while the Parquet file is written.
            job.complete_task(1, 1, payload)

        with patch("fornax_cutouts.jobs.tasks.CutoutResults") as mock_writer:
            mock_writer.return_value.add_results.side_effect = finish_late
            write_results.run(job_id=job_id, batch_num=1)

        assert len(mock_writer.return_value.add_results.call_args.kwargs["results"]) == 1

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.completed_task_count)) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        mock_batch.assert_called_once()

    @patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
    def test_redelivery_after_requeue_does_not_duplicate_pending(
        self, mock_revoke, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        descriptors = [descriptor(job_id, "a.fits"), descriptor(job_id, "b.fits")]
        _store_batch_descriptors(sync_redis, job_id, 1, descriptors)
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.hset(keys.batch_started(1), "1", "1")

        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        job.close_batch(1)
        job.requeue_missing_batch_tasks(1, [(1, descriptors[1])])
        job.increment_total_pending_tasks(1)

        write_results.run(job_id=job_id, batch_num=1)

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_TASKS_KEY)) == 1
        mock_batch.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 2},
            task_id=f"batch_cutouts-{job_id}-2",
        )

    def test_completes_job_when_counts_match(self, mock_redis_factory, mock_batch, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        _store_batch_descriptors(sync_redis, job_id, 1, [descriptor(job_id, "a.fits")])
        sync_redis.set(keys.total_task_count, 1)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)

        write_results.run(job_id=job_id, batch_num=1)

        uws = sync_redis.json().get(keys.uws)
        assert uws["phase"] == ExecutionPhase.COMPLETED
        assert uws["end_time"] is not None
        assert "error_summary" not in uws
        mock_batch.assert_not_called()

    def test_fails_job_when_counts_do_not_match_and_nothing_is_in_flight(
        self, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        _store_batch_descriptors(sync_redis, job_id, 1, [descriptor(job_id, "a.fits")])
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)

        write_results.run(job_id=job_id, batch_num=1)

        uws = sync_redis.json().get(keys.uws)
        assert uws["phase"] == ExecutionPhase.ERROR
        assert uws["error_summary"]["message"] == "No next batch and job not complete, unexpected state"
        assert uws["end_time"] is not None
        mock_batch.assert_not_called()

    def test_waits_while_job_is_in_flight(self, mock_redis_factory, mock_batch, sync_redis, job_id):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        _store_batch_descriptors(sync_redis, job_id, 1, [descriptor(job_id, "a.fits")])
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        # A later batch owns the in-flight work, so this write is stale and must leave the counters alone.
        sync_redis.set(keys.current_batch_num, 2)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)

        write_results.run(job_id=job_id, batch_num=1)

        uws = sync_redis.json().get(keys.uws)
        assert uws["phase"] == ExecutionPhase.EXECUTING
        assert uws.get("end_time") is None
        assert "error_summary" not in uws
        assert sync_redis.lrange(keys.pending_tasks, 0, -1) == []
        assert int(sync_redis.get(keys.executing_task_count)) == 1
        mock_batch.assert_not_called()

    def test_stale_inflight_counts_are_reset_and_job_completes(
        self, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        _store_batch_descriptors(sync_redis, job_id, 1, [descriptor(job_id, "a.fits")])
        sync_redis.set(keys.total_task_count, 1)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.set(keys.queued_task_count, 2)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)

        write_results.run(job_id=job_id, batch_num=1)

        assert sync_redis.json().get(keys.uws)["phase"] == ExecutionPhase.COMPLETED
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        mock_batch.assert_not_called()

    def test_stale_inflight_counts_do_not_hide_missing_results(
        self, mock_redis_factory, mock_batch, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        _store_batch_descriptors(sync_redis, job_id, 1, [descriptor(job_id, "a.fits")])
        sync_redis.set(keys.total_task_count, 2)
        sync_redis.set(keys.completed_task_count, 1)
        sync_redis.set(keys.executing_task_count, 1)
        sync_redis.set(keys.current_batch_num, 1)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)

        write_results.run(job_id=job_id, batch_num=1)

        uws = sync_redis.json().get(keys.uws)
        assert uws["phase"] == ExecutionPhase.ERROR
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        mock_batch.assert_not_called()


def _run_redelivered_cutout(job_id: str):
    return execute_cutout.run(
        job_id=job_id,
        source_file="a.fits",
        target=TargetPosition(ra=10.0, dec=20.0),
        size=SizeSpec(x=256, y=256, units="px"),
        batch_num=1,
        increment_id=0,
    )


@patch("fornax_cutouts.jobs.tasks.generate_cutout")
@patch("fornax_cutouts.jobs.tasks.write_results.apply_async")
@patch("fornax_cutouts.jobs.tasks.celery_app.control.revoke")
@patch("fornax_cutouts.jobs.tasks.redis_client_factory")
class TestExecuteCutoutRedelivery:
    def test_skips_redelivery_while_batch_is_outstanding(
        self, mock_redis_factory, mock_revoke, mock_write_results, mock_generate, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.set(keys.batch_outstanding(1), 1)
        sync_redis.set(keys.queued_task_count, 1)

        assert _run_redelivered_cutout(job_id) is None

        mock_generate.assert_not_called()
        mock_write_results.assert_not_called()
        mock_revoke.assert_not_called()
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert sync_redis.hexists(keys.batch_started(1), "0") == 0

    def test_skips_redelivery_and_enqueues_write_when_batch_is_finished(
        self, mock_redis_factory, mock_revoke, mock_write_results, mock_generate, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        sync_redis.hset(keys.batch_results(1), "0", "null")
        sync_redis.set(keys.batch_outstanding(1), 0)
        sync_redis.set(keys.queued_task_count, 1)

        assert _run_redelivered_cutout(job_id) is None

        mock_generate.assert_not_called()
        mock_revoke.assert_called_once_with(f"batch_watchdog-{job_id}-1", terminate=False)
        mock_write_results.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 1},
            task_id=f"write_results-{job_id}-1",
        )
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert sync_redis.hexists(keys.batch_started(1), "0") == 0

    def test_skips_when_batch_closes_before_start(
        self, mock_redis_factory, mock_revoke, mock_write_results, mock_generate, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.set(keys.batch_outstanding(1), 1)
        job.close_batch(1)

        assert _run_redelivered_cutout(job_id) is None

        mock_generate.assert_not_called()
        mock_write_results.assert_not_called()
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert sync_redis.hexists(keys.batch_started(1), "0") == 0

    def test_skips_when_start_task_reports_closed_batch(
        self, mock_redis_factory, mock_revoke, mock_write_results, mock_generate, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.set(keys.batch_outstanding(1), 1)
        original_start = SyncRedisCutoutJob.start_task

        def close_then_start(self, batch_num, increment_id):
            self.close_batch(batch_num)
            return original_start(self, batch_num, increment_id)

        with patch.object(SyncRedisCutoutJob, "start_task", close_then_start):
            assert _run_redelivered_cutout(job_id) is None

        mock_generate.assert_not_called()
        mock_write_results.assert_not_called()
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert sync_redis.hexists(keys.batch_started(1), "0") == 0

    def test_redelivery_of_started_cutout_still_generates(
        self, mock_redis_factory, mock_revoke, mock_write_results, mock_generate, sync_redis, job_id
    ):
        mock_redis_factory.return_value = sync_redis
        keys = RedisKeys(job_id)
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        sync_redis.set(keys.queued_task_count, 1)
        sync_redis.set(keys.batch_outstanding(1), 1)
        job.start_task(1, 0)
        mock_generate.return_value = CutoutResponse(mission="ps1", position=(10.0, 20.0), size_px=(256, 256))

        result = _run_redelivered_cutout(job_id)

        mock_generate.assert_called_once()
        assert result is not None
        assert sync_redis.hexists(keys.batch_results(1), "0") == 1


def test_cutout_tasks_use_configured_time_limit():
    assert execute_cutout.time_limit == CONFIG.cutout.time_limit
    assert execute_color_preview.time_limit == CONFIG.cutout.time_limit
    assert execute_cutout.soft_time_limit == max(1, int(CONFIG.cutout.time_limit * 0.75))
    assert execute_color_preview.soft_time_limit == max(1, int(CONFIG.cutout.time_limit * 0.75))
