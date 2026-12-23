import os
from typing import Final

################
# Deployment
################

AWS_S3_REGION: Final[str] = os.getenv("AWS_S3_REGION", "us-east-1")

################
# S3FS Configuration
################

S3FS_BLOCK_SIZE_MIB: Final[float] = float(os.environ.get("S3FS_BLOCK_SIZE", "1.0"))
S3FS_BLOCK_SIZE_BYTES: Final[int | None] = int(S3FS_BLOCK_SIZE_MIB * 1024 * 1024) if S3FS_BLOCK_SIZE_MIB > 0 else None

################
# File Suffixes
################
FITS_SUFFIXES = (".fit", ".fits", ".fts", ".fits.gz", ".fits.fz")
ASDF_SUFFIXES = (".asdf",)

################
# Placeholder Missions
################
SYNC_MISSIONS = ("sync", "sync_cutout")
PLACEHOLDER_MISSIONS = frozenset(("", *SYNC_MISSIONS))

################
# Queues
################
CUTOUTS_QUEUE = "cutouts"
HIGH_MEM_QUEUE = "high_mem"
LARGE_CUTOUTS_QUEUE = "large_cutouts"

VALID_QUEUES = [
    CUTOUTS_QUEUE,
    HIGH_MEM_QUEUE,
    LARGE_CUTOUTS_QUEUE,
]
