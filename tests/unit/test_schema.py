"""Tests for the schema module."""

import pandera.pandas as pa
import pytest
from typeguard import typechecked

from bfb_delivery.lib.constants import IntermediateColumns, SpokeColumns
from bfb_delivery.lib.schema import (
    PlansAssignDriversIn,
    SpokePlansFromDict,
    SpokePlansOut,
    SpokePlansTransformIn,
    SpokeRoutesTransformOut,
    SpokeRoutesWriteIn,
    Stops,
)

_TWO_WORDS_CHECK = "at_least_two_words"


@typechecked
def _check_names(model: type[pa.DataFrameModel], column: str) -> list[str]:
    return [check.name for check in model.to_schema().columns[column].checks]


@pytest.mark.parametrize(
    "model, column",
    [
        (Stops, IntermediateColumns.SHEET_NAME),
        (PlansAssignDriversIn, IntermediateColumns.ROUTE_TITLE),
    ],
)
@typechecked
def test_upload_titles_require_two_words(model: type[pa.DataFrameModel], column: str) -> None:
    """Titles we upload to Spoke must follow the "date driver" naming convention."""
    assert _TWO_WORDS_CHECK in _check_names(model=model, column=column)


@pytest.mark.parametrize(
    "model, column",
    [
        (SpokePlansOut, SpokeColumns.TITLE),
        (SpokePlansFromDict, SpokeColumns.TITLE),
        (SpokePlansTransformIn, SpokeColumns.TITLE),
        (SpokeRoutesTransformOut, IntermediateColumns.DRIVER_SHEET_NAME),
        (SpokeRoutesTransformOut, IntermediateColumns.ROUTE_TITLE),
        (SpokeRoutesWriteIn, IntermediateColumns.DRIVER_SHEET_NAME),
    ],
)
@pytest.mark.parametrize(
    "check_name, expected_present",
    [
        # Need not follow the naming convention.
        (_TWO_WORDS_CHECK, False),
        # Still must be non-blank, since titles become sheet and file names.
        ("str_matches", True),
    ],
)
@typechecked
def test_download_title_checks(
    model: type[pa.DataFrameModel], column: str, check_name: str, expected_present: bool
) -> None:
    """Titles we download from Spoke need not follow the naming convention, but are non-blank.

    https://github.com/crickets-and-comb/bfb_delivery/issues/143
    """
    assert (check_name in _check_names(model=model, column=column)) == expected_present
