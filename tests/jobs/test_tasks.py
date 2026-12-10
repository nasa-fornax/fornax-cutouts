"""Tests for Celery task helpers."""

from __future__ import annotations

import json
from unittest.mock import Mock, patch

import pytest
from vo_models.uws.types import ExecutionPhase

from fornax_cutouts.jobs.redis import TOTAL_PENDING_TASKS_KEY, RedisKeys, SyncRedisCutoutJob
from fornax_cutouts.jobs.tasks import (
    HIGH_MEM_QUEUE,
    batch_cutouts,
    batch_watchdog,
    cutout_queue_for_size,
    execute_cutout,
    write_results,
)
from fornax_cutouts.models.base import TargetPosition
from fornax_cutouts.models.cutouts import CutoutResponse
from fornax_cutouts.sources import cutout_registry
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
