"""Tests for tiny utility helpers."""
from __future__ import annotations

import re

from src.utils.helpers import new_run_id


def test_new_run_id_has_expected_shape():
    run_id = new_run_id()

    assert re.fullmatch(r"\d{8}T\d{6}_[0-9a-f]{6}", run_id)


def test_new_run_id_is_unique():
    assert new_run_id() != new_run_id()