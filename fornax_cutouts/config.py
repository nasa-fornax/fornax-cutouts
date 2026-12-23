from enum import StrEnum
from pathlib import Path

from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class DeploymentType(StrEnum):
    LOCAL = "local"
    AWS = "aws"


class DeploymentEnvironment(StrEnum):
    SANDBOX = "sb"
    DEV = "dev"
    TEST = "test"
    PROD = "prod"


class RedisConfig(BaseModel):
    host: str = "localhost"
    port: int = 6379
    is_cluster: bool = False
    use_ssl: bool = False
    search_en: bool = False

    @property
    def uri(self):
        return f"redis{'s' if self.use_ssl else ''}://{self.host}:{self.port}/0"

    @property
    def connection_kwargs(self):
        return {
            "host": self.host,
            "port": self.port,
            "ssl": self.use_ssl,
        }


class WorkerConfig(BaseModel):
    redis_prefix: str | None = None
    batch_size_per_worker: int = 5
    prefetch_multiplier: int = 1
    max_tasks_per_child: int = 50
    batch_watchdog_timeout_minutes: int = 45
    batch_cutouts_max_retries: int = 5
    batch_cutouts_retry_delay_seconds: int = 30


class CutoutConfig(BaseModel):
    large_pixel_area: int = 2000 * 2000
    time_limit_seconds: float = 40.0
    soft_time_limit_seconds: float | None = None
    sync_timeout_seconds: float = 15.0

    @model_validator(mode="after")
    def validate_time_limit_and_soft_time_limit(self):
        """
        Validate the time limit is greater than the soft time limit.
        If the soft time limit is not set, set it to 75% of the time limit.
        """
        if self.soft_time_limit_seconds is not None and self.soft_time_limit_seconds >= self.time_limit_seconds:
            raise ValueError("soft_time_limit_seconds must be less than time_limit_seconds")
        if self.soft_time_limit_seconds is None:
            self.soft_time_limit_seconds = self.time_limit_seconds * 0.75
        return self


class StorageConfig(BaseModel):
    prefix: str = "/tmp"
    return_signed_urls: bool = False

    @property
    def is_s3(self):
        return self.prefix.startswith("s3://")


class LoggingConfig(BaseModel):
    name: str = "fornax_cutouts"
    level: str = "info"
    format: str = "text"  # "text" or "json"


class CutoutLimitConfig(BaseModel):
    enabled: bool = False
    anon_cutout_limit: int = 10
    window_seconds: int = 60
    principal_resolver: Path | None = None


class FornaxCutoutsConfig(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="cutouts__",
        env_nested_delimiter="__",
        env_file=".env",
    )

    service_name: str = "Fornax Cutouts"

    deployment_type: DeploymentType = DeploymentType.LOCAL
    deployment_environment: DeploymentEnvironment = DeploymentEnvironment.DEV

    redis: RedisConfig = Field(default_factory=RedisConfig)
    worker: WorkerConfig = Field(default_factory=WorkerConfig)
    log: LoggingConfig = Field(default_factory=LoggingConfig)
    cutout: CutoutConfig = Field(default_factory=CutoutConfig)
    cutout_limit: CutoutLimitConfig = Field(default_factory=CutoutLimitConfig)

    num_trusted_proxies: int = Field(default=0, ge=0)

    sync_ttl: int = 1 * 60 * 60  # 1 Hour
    async_ttl: int = 7 * 24 * 60 * 60  # 1 Week

    source_path: Path

    storage: StorageConfig = Field(default_factory=StorageConfig)

    @model_validator(mode="after")
    def set_redis_prefix_from_service_name(self):
        if self.worker.redis_prefix is None:
            self.worker.redis_prefix = self.service_name.lower().replace(" ", "-")
        return self


CONFIG = FornaxCutoutsConfig()
