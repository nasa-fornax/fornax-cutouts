"""Tests for RedisKeys and SyncRedisCutoutJob TTL behavior."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from vo_models.uws.types import ExecutionPhase

from fornax_cutouts.config import CONFIG
from fornax_cutouts.jobs.redis import (
    AsyncRedisCutoutJob,
    RedisKeys,
    SyncRedisCutoutJob,
    _build_uws_jobs_search_query,
    _filter_uws_jobs_by_owner_id,
    _filter_uws_jobs_by_phase,
)
from tests.jobs.helpers import descriptor

_JOB_ID = "abcd1234"
_POSITIONS = ["10.0, 20.0", "30.0, 40.0"]


class TestUWSJobPhaseFiltering:
    def test_build_search_query_single_phase(self):
        query = _build_uws_jobs_search_query([ExecutionPhase.QUEUED])
        assert query == "@phase:{QUEUED} -@phase:{ARCHIVED} @has_owner:[0 0] "

    def test_build_search_query_multiple_phases(self):
        query = _build_uws_jobs_search_query([ExecutionPhase.QUEUED, ExecutionPhase.EXECUTING])
        assert query == "@phase:{QUEUED | EXECUTING} -@phase:{ARCHIVED} @has_owner:[0 0] "

    def test_build_search_query_archived_only(self):
        query = _build_uws_jobs_search_query([ExecutionPhase.ARCHIVED])
        assert query == "@phase:{ARCHIVED} @has_owner:[0 0] "

    def test_build_search_query_without_phase_excludes_archived(self):
        query = _build_uws_jobs_search_query([])
        assert query == "-@phase:{ARCHIVED} @has_owner:[0 0] "

    def test_build_search_query_with_after(self):
        after = datetime(2024, 1, 1, tzinfo=UTC)
        query = _build_uws_jobs_search_query([ExecutionPhase.QUEUED], after=after)
        assert f"@creation_time:[{after.timestamp()} +inf] " in query
        assert query.endswith("@has_owner:[0 0] ")

    def test_build_search_query_matches_owner(self):
        query = _build_uws_jobs_search_query([ExecutionPhase.QUEUED], owner_id="owner-a")
        assert query.endswith("@owner_id:{owner\\-a} ")

    def test_build_search_query_without_owner_requires_missing_field(self):
        query = _build_uws_jobs_search_query([ExecutionPhase.QUEUED], owner_id=None)
        assert query.endswith("@has_owner:[0 0] ")

    def test_filter_jobs_by_single_phase(self):
        jobs = [
            {"job_id": "a", "phase": ExecutionPhase.PENDING},
            {"job_id": "b", "phase": ExecutionPhase.EXECUTING},
        ]
        filtered = _filter_uws_jobs_by_phase(jobs, [ExecutionPhase.EXECUTING])
        assert [job["job_id"] for job in filtered] == ["b"]

    def test_filter_jobs_excludes_archived_by_default(self):
        jobs = [
            {"job_id": "a", "phase": ExecutionPhase.PENDING},
            {"job_id": "b", "phase": ExecutionPhase.ARCHIVED},
        ]
        filtered = _filter_uws_jobs_by_phase(jobs, [])
        assert [job["job_id"] for job in filtered] == ["a"]


class TestUWSJobOwnerFiltering:
    def test_anonymous_sees_unowned_jobs_only(self):
        jobs = [
            {"job_id": "anon-a"},
            {"job_id": "anon-b", "owner_id": None},
            {"job_id": "owned", "owner_id": "owner-a"},
        ]
        filtered = _filter_uws_jobs_by_owner_id(jobs, None)
        assert [job["job_id"] for job in filtered] == ["anon-a", "anon-b"]

    def test_owner_sees_only_their_jobs(self):
        jobs = [
            {"job_id": "anon"},
            {"job_id": "owned-a", "owner_id": "owner-a"},
            {"job_id": "owned-b", "owner_id": "owner-b"},
        ]
        filtered = _filter_uws_jobs_by_owner_id(jobs, "owner-a")
        assert [job["job_id"] for job in filtered] == ["owned-a"]


class TestAsyncJobTTL:
    async def test_job_creation_sets_ttl(self, sync_redis, async_redis):
        job = AsyncRedisCutoutJob(redis_client=async_redis, job_id="newjob01")
        await job.create_job(parameters={"position": _POSITIONS, "size": 256})

        keys = RedisKeys("newjob01")
        for key in keys.job_keys:
            if sync_redis.exists(key):
                ttl = sync_redis.ttl(key)
                assert 0 < ttl <= CONFIG.async_ttl

    def test_uws_ttl_survives_phase_update(self, sync_redis, job_id):
        keys = RedisKeys(job_id)
        ttl_before = sync_redis.ttl(keys.uws)
        assert ttl_before > 0
        sync_redis.json().set(keys.uws, "$.phase", ExecutionPhase.EXECUTING)
        ttl_after = sync_redis.ttl(keys.uws)
        assert ttl_after > 0
        assert abs(ttl_after - ttl_before) <= 2


class TestSyncRedisCutoutJobLifecycle:
    def test_start_job_sets_executing_and_start_time(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        job.start_job()
        uws = sync_redis.json().get(RedisKeys(job_id).uws)
        assert uws["phase"] == ExecutionPhase.EXECUTING
        assert uws["start_time"] is not None

    def test_start_job_is_idempotent(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        job.start_job()
        start_time = sync_redis.json().get(RedisKeys(job_id).uws, "$.start_time")[0]
        job.start_job()
        assert sync_redis.json().get(RedisKeys(job_id).uws, "$.start_time")[0] == start_time


class TestSyncRedisCutoutJobOwner:
    def test_get_job_owner_id_returns_stored_owner(self, sync_redis, job_id):
        sync_redis.json().set(RedisKeys(job_id).uws, "$.owner_id", "owner-a")
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        assert job.get_job_owner_id() == "owner-a"

    def test_get_job_owner_id_returns_none_when_unset(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        assert job.get_job_owner_id() is None

    def test_get_job_owner_id_returns_none_when_null(self, sync_redis, job_id):
        sync_redis.json().set(RedisKeys(job_id).uws, "$.owner_id", None)
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        assert job.get_job_owner_id() is None


class TestSyncRedisCutoutJobTTL:
    def test_set_total_task_count_preserves_ttl(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        keys = RedisKeys(job_id)
        ttl_before = sync_redis.ttl(keys.total_task_count)
        assert ttl_before > 0
        job.set_total_task_count(42)
        ttl_after = sync_redis.ttl(keys.total_task_count)
        assert ttl_after > 0
        assert abs(ttl_after - ttl_before) == 0

    def test_push_pending_tasks_ttl(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        keys = RedisKeys(job_id)
        job.push_pending_tasks([{"job_id": job_id, "source_file": "x.fits"}])
        assert 0 < sync_redis.ttl(keys.pending_tasks) <= CONFIG.async_ttl

    def test_batch_keys_ttl(self, sync_redis, job_id):
        job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
        keys = RedisKeys(job_id)
        sync_redis.rpush(keys.pending_tasks, json.dumps({"job_id": job_id, "source_file": "x.fits"}))
        job.prepare_batch(1, 1)
        for key in (keys.batch_outstanding(1), keys.batch_descriptors(1)):
            assert 0 < sync_redis.ttl(key) <= CONFIG.async_ttl


def _prepare_batch(sync_redis, job_id: str, num_tasks: int) -> SyncRedisCutoutJob:
    job = SyncRedisCutoutJob(redis_client=sync_redis, job_id=job_id)
    job.push_pending_tasks([descriptor(job_id, f"{chr(ord('a') + i)}.fits") for i in range(num_tasks)])
    job.prepare_batch(1, num_tasks)
    return job


class TestSyncRedisCutoutJobTaskOperations:
    def test_skip_task_updates_counters_and_result(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        remaining = job.skip_task(1, 0)

        assert remaining == 1
        assert sync_redis.hget(keys.batch_results(1), "0") == "null"
        assert int(sync_redis.get(keys.skipped_task_count)) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert job.get_batch_outstanding(1) == 1
        assert job.get_batch_results(1) == {0: None}

    def test_skip_task_returns_zero_for_last_task(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        job.start_task(1, 0)

        remaining = job.skip_task(1, 0)

        assert remaining == 0
        assert job.get_batch_outstanding(1) == 0

    def test_fail_task_records_failure_and_updates_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)
        task_kwargs = descriptor(job_id, "a.fits")

        remaining = job.fail_task(1, 0, task_kwargs, "cutout failed")

        assert remaining == 1
        assert task_kwargs["error_message"] == "cutout failed"
        assert sync_redis.hget(keys.batch_results(1), "0") == "null"
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert job.get_batch_outstanding(1) == 1
        failed = json.loads(sync_redis.lrange(keys.failed_tasks, 0, -1)[0])
        assert failed["source_file"] == "a.fits"
        assert failed["error_message"] == "cutout failed"

    def test_start_task_redelivery_does_not_move_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)

        assert job.start_task(1, 0) == 1
        assert job.start_task(1, 0) == 0

        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 1

    def test_complete_task_redelivery_does_not_move_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        assert job.complete_task(1, 0, '{"mission": "ps1"}') == 1
        assert job.complete_task(1, 0, '{"mission": "ps1"}') == 1

        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(keys.completed_task_count)) == 1
        assert job.get_batch_outstanding(1) == 1

    def test_skip_task_redelivery_does_not_move_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        assert job.skip_task(1, 0) == 1
        assert job.skip_task(1, 0) == 1

        assert int(sync_redis.get(keys.skipped_task_count)) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert job.get_batch_outstanding(1) == 1

    def test_fail_task_redelivery_does_not_append_again(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)
        task_kwargs = descriptor(job_id, "a.fits")

        assert job.fail_task(1, 0, task_kwargs, "cutout failed") == 1
        assert job.fail_task(1, 0, task_kwargs, "cutout failed") == 1

        assert sync_redis.llen(keys.failed_tasks) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert job.get_batch_outstanding(1) == 1


class TestClosedBatch:
    def test_finish_after_close_is_dropped_without_moving_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        job.close_batch(1)

        assert job.batch_is_closed(1) is True
        assert job.complete_task(1, 0, '{"mission": "ps1"}') == 2
        assert job.get_batch_results(1) == {}
        assert int(sync_redis.get(keys.completed_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 1
        assert job.get_batch_outstanding(1) == 2

    def test_failed_and_skipped_after_close_are_dropped(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)
        job.start_task(1, 1)
        job.close_batch(1)

        job.skip_task(1, 0)
        job.fail_task(1, 1, descriptor(job_id, "b.fits"), "cutout failed")

        assert int(sync_redis.get(keys.skipped_task_count)) == 0
        assert sync_redis.llen(keys.failed_tasks) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 2

    def test_start_after_close_does_not_move_counters(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)

        job.close_batch(1)

        assert job.start_task(1, 0) == -1
        assert int(sync_redis.get(keys.queued_task_count)) == 1
        assert int(sync_redis.get(keys.executing_task_count)) == 0

    def test_start_of_already_started_task_after_close_returns_closed(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)

        assert job.start_task(1, 0) == 1
        job.close_batch(1)

        assert job.start_task(1, 0) == -1
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 1

    def test_close_marker_survives_batch_cleanup(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        job.close_batch(1)

        job.delete_batch_keys(1)

        assert job.batch_is_closed(1) is True
        assert 0 < sync_redis.ttl(RedisKeys(job_id).batch_closed(1)) <= CONFIG.async_ttl

    def test_requeue_missing_is_idempotent(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 2)
        keys = RedisKeys(job_id)
        job.start_task(1, 1)
        missing = [(1, descriptor(job_id, "b.fits"))]

        assert job.requeue_missing_batch_tasks(1, missing) == 1
        assert job.requeue_missing_batch_tasks(1, missing) == 0

        pending = [json.loads(raw) for raw in sync_redis.lrange(keys.pending_tasks, 0, -1)]
        assert pending == [descriptor(job_id, "b.fits")]
        assert int(sync_redis.get(keys.executing_task_count)) == 0

        job.delete_batch_keys(1)
        assert sync_redis.exists(keys.batch_requeued(1))
        assert 0 < sync_redis.ttl(keys.batch_requeued(1)) <= CONFIG.async_ttl


class _OmitFollowUpPipelines:
    """Run the first pipeline and drop every later one, as if the worker died between them."""

    def __init__(self, client):
        self.calls = 0
        self._client = client
        self._pipeline = client.pipeline

    def __enter__(self):
        def pipeline(*args, **kwargs):
            self.calls += 1
            pipe = self._pipeline(*args, **kwargs)
            if self.calls > 1:
                pipe.execute = lambda *a, **k: None
            return pipe

        self._client.pipeline = pipeline
        return self

    def __exit__(self, *exc):
        del self._client.pipeline
        return False


class TestTaskCounterAtomicity:
    def test_start_task_counters_consistent_without_followup_pipeline(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)

        with _OmitFollowUpPipelines(sync_redis) as guard:
            assert job.start_task(1, 0) == 1
            assert job.start_task(1, 0) == 0

        assert guard.calls <= 1
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 1
        assert sync_redis.hexists(keys.batch_started(1), "0")
        assert 0 < sync_redis.ttl(keys.batch_started(1)) <= CONFIG.async_ttl

    def test_complete_task_counters_consistent_without_followup_pipeline(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        with _OmitFollowUpPipelines(sync_redis) as guard:
            assert job.complete_task(1, 0, '{"mission": "ps1"}') == 0
            assert job.complete_task(1, 0, '{"mission": "other"}') == 0

        assert guard.calls <= 1
        assert sync_redis.hget(keys.batch_results(1), "0") == '{"mission": "ps1"}'
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(keys.completed_task_count)) == 1
        assert job.get_batch_outstanding(1) == 0
        assert 0 < sync_redis.ttl(keys.batch_results(1)) <= CONFIG.async_ttl

    def test_skip_task_counters_consistent_without_followup_pipeline(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)

        with _OmitFollowUpPipelines(sync_redis) as guard:
            assert job.skip_task(1, 0) == 0
            assert job.skip_task(1, 0) == 0

        assert guard.calls <= 1
        assert sync_redis.hget(keys.batch_results(1), "0") == "null"
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert int(sync_redis.get(keys.skipped_task_count)) == 1
        assert job.get_batch_outstanding(1) == 0

    def test_fail_task_counters_consistent_without_followup_pipeline(self, sync_redis, job_id):
        job = _prepare_batch(sync_redis, job_id, 1)
        keys = RedisKeys(job_id)
        job.start_task(1, 0)
        task_kwargs = descriptor(job_id, "a.fits")
        duplicate = descriptor(job_id, "a.fits")

        with _OmitFollowUpPipelines(sync_redis) as guard:
            assert job.fail_task(1, 0, task_kwargs, "cutout failed") == 0
            assert job.fail_task(1, 0, duplicate, "other failure") == 0

        assert guard.calls <= 1
        assert task_kwargs["error_message"] == "cutout failed"
        assert "error_message" not in duplicate
        assert sync_redis.llen(keys.failed_tasks) == 1
        failed = json.loads(sync_redis.lrange(keys.failed_tasks, 0, -1)[0])
        assert failed["error_message"] == "cutout failed"
        assert int(sync_redis.get(keys.queued_task_count)) == 0
        assert int(sync_redis.get(keys.executing_task_count)) == 0
        assert job.get_batch_outstanding(1) == 0
        assert 0 < sync_redis.ttl(keys.failed_tasks) <= CONFIG.async_ttl
