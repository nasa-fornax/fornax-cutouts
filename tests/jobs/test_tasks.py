"""Tests for Celery task helpers."""

from __future__ import annotations

import json
from unittest.mock import patch

import pytest
from vo_models.uws.types import ErrorType, ExecutionPhase

from fornax_cutouts.jobs.redis import TOTAL_PENDING_TASKS_KEY, AsyncRedisCutoutJob, RedisKeys, SyncRedisCutoutJob
from fornax_cutouts.jobs.tasks import batch_watchdog, schedule_job
from fornax_cutouts.sources import AbstractMissionSource, MissionMetadata, UnsupportedParameterError, cutout_registry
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

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1], descriptors[2]]
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_TASKS_KEY)) == 2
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

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptors[1]]
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(TOTAL_PENDING_TASKS_KEY)) == 1
        assert SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id).get_batch_outstanding(1) == 0
        mock_revoke.assert_called_once_with(f"execute_cutout-{job_id}-1-1", terminate=True)
        mock_write_results.apply_async.assert_called_once_with(
            kwargs={"job_id": job_id, "batch_num": 1},
            task_id=f"write_results-{job_id}-1",
        )


class _UnsupportedFilterSource(AbstractMissionSource):
    metadata = MissionMetadata(name="unsupported", pixel_size=1.0, max_cutout_size=1000, filter=["g"], survey=[])

    def get_filenames(self, position, filter=None, **kwargs):
        raise UnsupportedParameterError("filter", reason="'g' is not available", mission="unsupported")


@pytest.fixture
def unsupported_source():
    snapshot = dict(cutout_registry._SOURCES)
    cutout_registry._SOURCES["unsupported"] = _UnsupportedFilterSource()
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
def test_schedule_job_fails_on_unsupported_parameter(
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
