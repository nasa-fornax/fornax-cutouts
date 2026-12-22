"""Tests for cutout configuration validation."""

import pytest
from pydantic import ValidationError

from fornax_cutouts.config import CutoutConfig


def test_soft_time_limit_defaults_to_seventy_five_percent():
    config = CutoutConfig()
    assert config.time_limit_seconds == 40.0
    assert config.soft_time_limit_seconds == 30.0


def test_soft_time_limit_must_be_less_than_time_limit():
    with pytest.raises(ValidationError, match="soft_time_limit_seconds must be less than time_limit_seconds"):
        CutoutConfig(time_limit_seconds=10, soft_time_limit_seconds=10)
