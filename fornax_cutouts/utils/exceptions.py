class CutoutJobNotFoundError(Exception):
    def __init__(self, job_id: str):
        self.job_id = job_id
        super().__init__(f"Cutout job {job_id} not found")


class CutoutLimitExceededError(Exception):
    def __init__(
        self,
        limit: int,
        used: int,
        requested: int,
        retry_after: int,
        limit_hit_info: str = "",
    ):
        self.limit = limit
        self.used = used
        self.requested = requested
        self.retry_after = retry_after
        self.limit_hit_info = limit_hit_info

        message = (
            f"Cutout limit exceeded: {used} used + at least {requested} requested > {limit} limit "
            f"(retry after {retry_after}s)"
        )
        if limit_hit_info:
            message = f"{message}\n{limit_hit_info}"
        super().__init__(message)


class PrincipalResolutionError(Exception):
    def __init__(self, provider: str, error: str):
        self.provider = provider
        self.error = error
        super().__init__(f"Auth provider {provider} failed to resolve principal: {error}")


class NoTasksRemainingInJobError(Exception):
    def __init__(self, job_id: str):
        self.job_id = job_id
        super().__init__(f"No cutout tasks remaining in {job_id}")


class TasksSchedulingDifferedError(Exception):
    def __init__(self, job_id: str, small_tasks_remaining: int, large_tasks_remaining: int):
        self.job_id = job_id
        self.small_tasks_remaining = small_tasks_remaining
        self.large_tasks_remaining = large_tasks_remaining
        super().__init__(
            f"Tasks scheduling differed for {job_id}: {small_tasks_remaining} small tasks and {large_tasks_remaining} large tasks remaining"
        )


class UnsupportedParameterError(ValueError):
    """A mission source cannot serve a request parameter or parameter value.

    The API returns it as a 400 response. The async worker fails the job with the message as its
    error summary.
    """

    def __init__(self, parameter: str, reason: str = "", mission: str = ""):
        self.parameter = parameter
        self.reason = reason
        self.mission = mission

        message = f"Parameter {parameter!r} is not supported"
        if mission:
            message = f"{message} by mission {mission!r}"
        if reason:
            message = f"{message}: {reason}"
        super().__init__(message)


class SourceFileResolutionException(Exception):
    """Exception raised when a source file cannot be resolved."""

    def __init__(self, source_file: str, message: str = ""):
        self.source_file = source_file
        self.message = message or f"Source file {source_file} could not be resolved"
        # Pass args matching __init__ so Celery's cls(*exc.args) deserialization doesn't double-wrap message.
        super().__init__(self.source_file, self.message)

    def __str__(self) -> str:
        return self.message
