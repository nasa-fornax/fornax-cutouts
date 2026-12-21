import asyncio
import uuid
from typing import Annotated
from urllib.parse import urlencode

from celery.exceptions import TaskRevokedError
from celery.result import AsyncResult
from fastapi import APIRouter, HTTPException, Query, Request, Response, status
from fastapi.responses import RedirectResponse
from fastapi_utils.cbv import cbv
from fsspec import AbstractFileSystem, filesystem

from fornax_cutouts.config import CONFIG
from fornax_cutouts.jobs.tasks import enqueue_task, execute_color_preview, execute_cutout
from fornax_cutouts.models.base import TargetPosition
from fornax_cutouts.models.cutouts import CutoutResponse
from fornax_cutouts.sources import cutout_registry
from fornax_cutouts.utils.exceptions import SourceFileResolutionException
from fornax_cutouts.utils.logging import get_logger
from fornax_cutouts.utils.units import SizeSpec, SizeUnit

sync_router = APIRouter(prefix="/cutouts", tags=["Sync Cutouts"])
_s3_fs: AbstractFileSystem | None = None
logger = get_logger()


def _get_s3_fs() -> AbstractFileSystem:
    """Get and/or assign the S3 filesystem singleton."""
    global _s3_fs
    fs = _s3_fs
    if fs is None:
        fs = filesystem("s3")
        _s3_fs = fs
    return fs


def _public_cutout_urls(ret: CutoutResponse) -> CutoutResponse:
    """
    Publicly sign cutout URLs for S3 storage and not already signed by the service.
    This allows the frontend to serve the cutouts directly from S3 storage.
    """
    if CONFIG.storage.is_s3:
        fs = _get_s3_fs()
        if ret.science and ret.science.startswith("s3://"):
            ret.science = fs.sign(ret.science, expiration=CONFIG.sync_ttl)
        if ret.preview and ret.preview.startswith("s3://"):
            ret.preview = fs.sign(ret.preview, expiration=CONFIG.sync_ttl)
    else:
        if ret.science:
            ret.science = ret.science.replace(CONFIG.storage.prefix, "")
        if ret.preview:
            ret.preview = ret.preview.replace(CONFIG.storage.prefix, "")
    return ret


def _check_max_cutout_and_preview_size(source_files: list[str], size: SizeSpec, preview_size_px: int | None) -> None:
    """Raise a 422 if either the cutout size or preview size exceeds the max cutout size of any mission inferred from ``source_files``."""

    mission_max_sizes: dict[str, int] = {}

    # get a list of the missions, and their max cutout sizes
    for source_file in source_files:
        mission = cutout_registry.infer_mission(source_file)
        if mission is None:
            continue
        if mission not in mission_max_sizes:
            mission_max_sizes[mission] = cutout_registry.get_mission(mission).metadata.max_cutout_size

    # check if the requested cutout size exceeds the max cutout size for any mission
    # or if the requested preview size exceeds the max cutout size for any mission
    for mission, max_size in mission_max_sizes.items():
        x_px, y_px = cutout_registry.resolve_size_px(mission, size)
        if x_px > max_size or y_px > max_size:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=(
                    f"Requested size of ({x_px}, {y_px}) px exceeds the maximum cutout size "
                    f"for mission '{mission}' ({max_size} px)"
                ),
            )

        if preview_size_px is not None and preview_size_px > max_size:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=(
                    f"Requested preview size of {preview_size_px} px exceeds the maximum preview size "
                    f"for mission '{mission}' ({max_size} px)"
                ),
            )


async def _wait_for_result(async_result: AsyncResult, timeout: float = 15.0, poll_interval: float = 0.2):
    """
    Poll for a Celery task result by repeatedly calling ready() instead of using the
    pubsub-based AsyncResult.get(). The pubsub get() holds a single socket open and is
    not safe to call concurrently from asyncio.to_thread: concurrent threads share the
    same pubsub connection and interleave RESP2 reads, producing InvalidResponse errors.
    ready() uses the normal connection pool (one pooled GET per call) and is safe.
    """
    try:
        async with asyncio.timeout(timeout):
            try:
                while not await asyncio.to_thread(async_result.ready):
                    await asyncio.sleep(poll_interval)
                return await asyncio.to_thread(async_result.get, propagate=True)
            except SourceFileResolutionException:
                raise
            except TaskRevokedError as exc:
                # Celery records an expired task as REVOKED with the reason "expired".
                if exc.args == ("expired",):
                    logger.warning(
                        "Sync cutout task expired: task_id=%s",
                        async_result.id,
                        extra={"event": "sync_cutout_expired", "task_id": async_result.id},
                    )
                    raise HTTPException(
                        status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail="Cutout task expired before starting"
                    )
                # Task revoked by celery for some other reason, log and raise a 500
                logger.exception(
                    "Sync cutout task was revoked: task_id=%s",
                    async_result.id,
                    extra={"event": "sync_cutout_revoked", "task_id": async_result.id},
                )
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Cutout task was revoked")
            except Exception:
                # Any other exception, log and raise a 500
                logger.exception(
                    "Sync cutout task failed: task_id=%s",
                    async_result.id,
                    extra={"event": "sync_cutout_failed", "task_id": async_result.id},
                )
                raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Cutout task failed")
    except TimeoutError:
        # handle the timeout error below
        pass

    logger.error(
        "Sync cutout task timed out: task_id=%s",
        async_result.id,
        extra={"event": "sync_cutout_timeout", "task_id": async_result.id, "timeout_s": timeout},
    )
    try:
        # Attempt to revoke the task
        await asyncio.wait_for(asyncio.to_thread(async_result.revoke, terminate=False), timeout=1.0)
    except Exception:
        # revoke is best-effort. jobs in-flight are not cancelled (only when queued), just log and continue
        logger.info(
            "Could not revoke sync cutout task: task_id=%s",
            async_result.id,
            extra={"event": "sync_cutout_revoke_failed", "task_id": async_result.id},
            exc_info=True,
        )
    raise HTTPException(
        status_code=status.HTTP_504_GATEWAY_TIMEOUT,
        detail=f"Sync cutout task did not complete within {timeout}s",
    )


@cbv(sync_router)
class CutoutsSyncHandler:
    @sync_router.get(
        "/sync",
        summary="Redirect to single cutout",
        description="Redirects to /sync/single, preserving all query parameters.",
    )
    async def get_cutout(self, request: Request):
        """
        Redirect to the /single endpoint, keeping all query params
        """
        query_params = dict(request.query_params)
        new_query = urlencode(query_params)
        redirect_url = f"{request.url.path}/single?{new_query}"
        return RedirectResponse(url=redirect_url, status_code=status.HTTP_303_SEE_OTHER)

    @sync_router.get(
        "/sync/single",
        summary="Generate single FITS/JPEG cutout",
        description="Generate a FITS and optional JPEG preview cutout for a specified source at given coordinates.",
        # Explicit response_model required because FastAPI cannot build a Pydantic field from CutoutResponse | Response;
        # Response instances (204) bypass response_model validation at runtime.
        response_model=CutoutResponse,
        # explicitly define non-200 responses to show in the openapi spec
        responses={
            status.HTTP_204_NO_CONTENT: {"description": "Cutout contains no data"},
            status.HTTP_404_NOT_FOUND: {"description": "Source file could not be resolved"},
            status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Cutout task failed or was revoked"},
            status.HTTP_504_GATEWAY_TIMEOUT: {"description": "Sync cutout task timed out"},
        },
    )
    async def get_single_cutout(
        self,
        filename: Annotated[str, Query(description="Publicly available source URL/S3 URI to generate a cutout for")],
        ra: Annotated[float, Query(description="Central RA coordinate to generate cutout for")],
        dec: Annotated[float, Query(description="Central Dec coordinate to generate cutout for")],
        size: Annotated[float, Query(description="Cutout width; height defaults to this if 'size_y' is omitted", gt=0)],
        size_y: Annotated[float | None, Query(description="Cutout height; defaults to 'size' (square)", gt=0)] = None,
        units: Annotated[
            SizeUnit, Query(description="Units for size/size_y: px (default), s (arcsec), m (arcmin), d (deg)")
        ] = "px",
        include_preview: Annotated[bool, Query(description="Include a JPEG preview of the cutout")] = True,
        preview_size_px: Annotated[
            int | None,
            Query(description="Size of the JPEG preview in pixels; defaults to the cutout's pixel size", ge=1),
        ] = None,
        job_id: Annotated[str, Query(description="Job ID to generate the cutout for")] = "",
    ) -> CutoutResponse | Response:
        """
        Generate a FITS and JPEG cutout for a specified source
        """

        size_spec = SizeSpec(x=size, y=size_y, units=units)
        _check_max_cutout_and_preview_size([filename], size_spec, preview_size_px)

        if not job_id:
            job_id = uuid.uuid4().hex[:8]

        output_dir = f"{CONFIG.storage.prefix}/cutouts/sync/{job_id}"
        task_uid = uuid.uuid4().hex[:12]

        async_result = await enqueue_task(
            execute_cutout,
            kwargs={
                "job_id": job_id,
                "source_file": filename,
                "target": TargetPosition(ra, dec),
                "size": size_spec.model_dump(),
                "generate_science": True,
                "generate_preview": include_preview,
                "preview_size_px": preview_size_px,
                "output_dir": output_dir,
                "mission": "sync",
            },
            task_id=f"sync-single-{job_id}-{task_uid}",
            priority=0,
            expires=CONFIG.redis.timeout,
        )
        ret = await _wait_for_result(async_result, timeout=CONFIG.redis.timeout)
        if ret is None:
            return Response(status_code=status.HTTP_204_NO_CONTENT)
        ret = CutoutResponse.model_validate(ret)

        # _public_cutout_urls() blocks via fsspec calls so run it in a thread to avoid blocking the event loop
        return await asyncio.to_thread(_public_cutout_urls, ret)

    @sync_router.get(
        "/sync/color",
        summary="Generate color JPEG cutout",
        description="Generate a color JPEG preview by combining red, green, and blue channel cutouts.",
        # Explicit response_model required because FastAPI cannot build a Pydantic field from CutoutResponse | Response;
        # Response instances (204) bypass response_model validation at runtime.
        response_model=CutoutResponse,
        # explicitly define non-200 responses to show in the openapi spec
        responses={
            status.HTTP_204_NO_CONTENT: {"description": "Cutout contains no data"},
            status.HTTP_404_NOT_FOUND: {"description": "Source file could not be resolved"},
            status.HTTP_500_INTERNAL_SERVER_ERROR: {"description": "Cutout task failed or was revoked"},
            status.HTTP_504_GATEWAY_TIMEOUT: {"description": "Sync cutout task timed out"},
        },
    )
    async def get_color_cutout(
        self,
        red: Annotated[str, Query(description="Red channel for a color cutout preview")],
        green: Annotated[str, Query(description="Green channel for a color cutout preview")],
        blue: Annotated[str, Query(description="Blue channel for a color cutout preview")],
        ra: Annotated[float, Query(description="Central RA coordinate to generate cutout for")],
        dec: Annotated[float, Query(description="Central Dec coordinate to generate cutout for")],
        size: Annotated[float, Query(description="Cutout width; height defaults to this if 'size_y' is omitted", gt=0)],
        size_y: Annotated[float | None, Query(description="Cutout height; defaults to 'size' (square)", gt=0)] = None,
        units: Annotated[
            SizeUnit, Query(description="Units for size/size_y: px (default), s (arcsec), m (arcmin), d (deg)")
        ] = "px",
        preview_size_px: Annotated[
            int | None,
            Query(description="Size of the JPEG preview in pixels; defaults to the cutout's pixel size", ge=1),
        ] = None,
        job_id: Annotated[str, Query(description="Job ID to generate the cutout for")] = "",
    ) -> CutoutResponse | Response:
        """
        Generate a color JPEG preview of a cutout
        """
        size_spec = SizeSpec(x=size, y=size_y, units=units)
        _check_max_cutout_and_preview_size([red, green, blue], size_spec, preview_size_px)

        if not job_id:
            job_id = uuid.uuid4().hex[:8]

        output_dir = f"{CONFIG.storage.prefix}/cutouts/sync/{job_id}"
        task_uid = uuid.uuid4().hex[:12]

        async_result = await enqueue_task(
            execute_color_preview,
            kwargs={
                "red": red,
                "green": green,
                "blue": blue,
                "target": TargetPosition(ra, dec),
                "size": size_spec.model_dump(),
                "preview_size_px": preview_size_px,
                "output_dir": output_dir,
            },
            task_id=f"sync-color-{job_id}-{task_uid}",
            priority=0,
            expires=CONFIG.redis.timeout,
        )
        ret = await _wait_for_result(async_result, timeout=CONFIG.redis.timeout)
        if ret is None:
            return Response(status_code=status.HTTP_204_NO_CONTENT)
        ret = CutoutResponse.model_validate(ret)

        # _public_cutout_urls() blocks via fsspec calls so run it in a thread to avoid blocking the event loop
        return await asyncio.to_thread(_public_cutout_urls, ret)
