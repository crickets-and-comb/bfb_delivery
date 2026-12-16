"""Unit tests for the data_cleaning module."""

import logging
import re
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from typing import Final, cast

import pandas as pd
import phonenumbers
import pytest
from typeguard import typechecked

from bfb_delivery.lib.constants import (
    BOX_TYPE_COLUMN_ALIASES,
    MAX_ORDER_COUNT,
    Columns,
    ProteinOptInValues,
)
from bfb_delivery.lib.formatting.data_cleaning import (
    _validate_stop_no,
    format_and_validate_data,
    format_column_names,
    standardize_box_type_column,
)

INVALID_NUMBERS: Final[list[str]] = [
    "+1"
    + str(
        cast(
            phonenumbers.PhoneNumber, phonenumbers.invalid_example_number(region_code="US")
        ).national_number
    ),
    "+15555555555",
]


class TestFormatColumnNames:
    """Test the format_column_names function."""

    @typechecked
    def test_format_column_names(self) -> None:
        """Test formatting column names."""
        # TODO: Int column names? Is that possible?
        # https://github.com/crickets-and-comb/bfb_delivery/issues/89
        columns = [f"  {Columns.NAME}  ", Columns.ADDRESS, f"  {Columns.PHONE}  "]
        expected = [Columns.NAME, Columns.ADDRESS, Columns.PHONE]
        # TODO: Rewrite to adjust df.
        # https://github.com/crickets-and-comb/bfb_delivery/issues/90
        assert format_column_names(columns=columns) == expected


# TODO: Test nulls, empty strings, and whitespace.
# https://github.com/crickets-and-comb/bfb_delivery/issues/91
class TestStandardizeBoxTypeColumn:
    """Test the standardize_box_type_column function.

    https://github.com/crickets-and-comb/bfb_delivery/issues/142
    """

    @pytest.mark.parametrize("alias", BOX_TYPE_COLUMN_ALIASES)
    @typechecked
    def test_renames_alias_to_box_type(self, alias: str) -> None:
        """Any accepted alias is renamed to "Box Type"."""
        df = pd.DataFrame({Columns.NAME: ["Recipient One"], alias: ["Basic"]})
        standardize_box_type_column(df=df)
        assert df.columns.to_list() == [Columns.NAME, Columns.BOX_TYPE]

    @typechecked
    def test_no_box_type_column_is_noop(self) -> None:
        """A DataFrame without a box-type column is left alone."""
        df = pd.DataFrame({Columns.NAME: ["Recipient One"], Columns.NOTES: ["Hi."]})
        standardize_box_type_column(df=df)
        assert df.columns.to_list() == [Columns.NAME, Columns.NOTES]

    @pytest.mark.parametrize(
        "aliases",
        [
            [first, second]
            for i, first in enumerate(BOX_TYPE_COLUMN_ALIASES)
            for second in BOX_TYPE_COLUMN_ALIASES[i + 1 :]
        ],
    )
    @typechecked
    def test_multiple_box_type_columns_raise(self, aliases: list[str]) -> None:
        """More than one box-type column is ambiguous, so raise."""
        df = pd.DataFrame({alias: ["Basic"] for alias in aliases})
        with pytest.raises(ValueError, match="Found multiple box-type columns"):
            standardize_box_type_column(df=df)


class TestFormatAndValidateData:
    """Test the format_and_validate_data function."""

    @pytest.mark.usefixtures("mock_is_valid_number")
    @pytest.mark.parametrize(
        "column_name, expected_values",
        [
            (
                Columns.DRIVER,
                [
                    "Driver",
                    "Driver",
                    "Boaty Mcboatface",
                    "Tim #2",
                    "YMCA",
                    "YMCA",
                    "Driver",
                    "Driver",
                    "Driver",
                ],
            ),
            (Columns.STOP_NO, [1, 2, 3, 4, 5, 6, 7, 8, 9]),
            (
                Columns.NAME,
                [
                    "Alice",
                    "Bob",
                    "Charlie MacBucket",
                    "David & Jonathan",
                    "Eve",
                    "Frank",
                    "Gina",
                    "Hank",
                    "Ivy",
                ],
            ),
            (
                Columns.ADDRESS,
                [
                    "123 Main St",
                    "456 Elm St",
                    "789 Oak St",
                    "1011 Pine St",
                    "1213 Cedar St",
                    "1315 Birch St",
                    "1417 Elm St",
                    "1519 Fir St",
                    "1619 Elm St",
                ],
            ),
            (
                Columns.PHONE,
                [
                    "+1 360-555-1234",
                    "+1 360-555-5678",
                    "+1 360-555-9012",
                    "+1 360-555-3456",
                    "+1 360-555-7890",
                    "",
                    "",
                    "",
                    "+1 360-555-1001",
                ],
            ),
            (
                Columns.EMAIL,
                [
                    "me@me.com",
                    "you@me.com",
                    "we@me.com",
                    "me@you.com",
                    "you@you.com",
                    "we@you.com",
                    "me@we.com",
                    "you@we.com",
                    "we@we.com",
                ],
            ),
            (Columns.NOTES, ["", "Drop the box.", "", "", "", "", "", "", ""]),
            (Columns.ORDER_COUNT, [1, 1, 1, 1, MAX_ORDER_COUNT, 1, 1, 1, 1]),
            (
                Columns.BOX_TYPE,
                [
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                    "BASIC",
                ],
            ),
            (
                Columns.NEIGHBORHOOD,
                ["YORK", "YORK", "YORK", "YORK", "YORK", "YORK", "YORK", "YORK", "YORK"],
            ),
            (
                Columns.PROTEIN_OPT_IN,
                [
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                    ProteinOptInValues.YES,
                ],
            ),
        ],
    )
    @typechecked
    def test_format_data(self, column_name: str, expected_values: list) -> None:
        """Test formatting and validating data."""
        columns = [
            Columns.DRIVER,
            Columns.STOP_NO,
            Columns.NAME,
            Columns.ADDRESS,
            Columns.PHONE,
            Columns.EMAIL,
            Columns.NOTES,
            Columns.ORDER_COUNT,
            Columns.BOX_TYPE,
            Columns.NEIGHBORHOOD,
            Columns.PROTEIN_OPT_IN,
        ]
        df = pd.DataFrame(
            columns=columns,
            data=[
                (
                    "Driver",
                    1,
                    "Alice",
                    "123 Main St",
                    "+13605551234",
                    "me@me.com",
                    "",
                    1,
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    " Driver",  # Test stripping whitespace.
                    " 2 ",  # Test stripping whitespace.
                    "Bob ",  # Test stripping whitespace.
                    " 456 Elm St",  # Test stripping whitespace.
                    " +13605555678 ",  # Test stripping whitespace.
                    "you@me.com ",  # Test stripping whitespace.
                    " Drop the box.",  # Test stripping whitespace.
                    "1 ",  # Test stripping whitespace.
                    " Basic ",  # Test stripping whitespace.
                    " York",  # Test stripping whitespace.
                    ProteinOptInValues.YES,
                ),
                (
                    "Boaty McBoatface",  # Test real name.
                    3.0,  # Test cast float.
                    "Charlie MacBucket",  # Test real name.
                    "789 Oak St",
                    "13605559012",  # Without +.
                    # TODO: File issue with email_validator.
                    # https://github.com/crickets-and-comb/bfb_delivery/issues/92
                    # Examples claim spaces are removed from domains.
                    "we@mE.cOm",  # Test domain case formatting.
                    "",
                    1.0,  # Test cast float.
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "Tim #2",  # Test special character and numbers.
                    "4.0 ",  # Test cast str float.
                    "David & Jonathan",  # Test special character.
                    "1011 Pine St",
                    13605553456,  # Test cast from int.
                    "me@you.com",
                    "",
                    "1.0",  # Test cast str float.
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "YMCA",  # This acronym should be preserved in uppercase.
                    5,
                    "Eve",
                    "1213 Cedar St",
                    "+1 (360) 555-7890",  # Test U.S. standard format.
                    "you@you.com",
                    "",
                    MAX_ORDER_COUNT,  # Test max order count.
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "Ymca",
                    6,
                    "Frank",
                    "1315 Birch St",
                    "",  # Test empty string.
                    "we@you.com",
                    "",
                    1,
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "Driver",
                    7,
                    "Gina",
                    "1417 Elm St",
                    None,  # Test null.
                    "me@we.com",
                    "",
                    1,
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "Driver",
                    8,
                    "Hank",
                    "1519 Fir St",
                    " ",  # Test empty white space.
                    "you@we.com",
                    "",
                    1,
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
                (
                    "Driver",
                    9,
                    "Ivy",
                    "1619 Elm St",
                    13605551001.0,  # Test float.
                    "we@we.com",
                    "",
                    1,
                    "Basic",
                    "York",
                    ProteinOptInValues.YES,
                ),
            ],
        )

        format_and_validate_data(df=df, columns=columns)
        assert df[column_name].to_list() == expected_values

    @pytest.mark.parametrize(
        "columns, df, expected_error_context",
        [
            (
                [Columns.STOP_NO, Columns.NAME],
                pd.DataFrame(columns=[Columns.STOP_NO, Columns.NAME], data=[(1, "Alice")]),
                nullcontext(),
            ),
            # Test missing columns raise an error.
            (
                [Columns.STOP_NO, Columns.NAME, Columns.EMAIL, Columns.ADDRESS],
                pd.DataFrame(columns=[Columns.STOP_NO, Columns.NAME], data=[(1, "Alice")]),
                pytest.raises(
                    ValueError,
                    match=(
                        re.escape(
                            "Columns not found in DataFrame: "
                            f"{[Columns.ADDRESS, Columns.EMAIL]}."
                        )
                    ),
                ),
            ),
            # Test columns not in formatters raise an error.
            (
                [Columns.STOP_NO, Columns.NAME, "extra_column"],
                pd.DataFrame(
                    columns=[Columns.STOP_NO, Columns.NAME, "extra_column"],
                    data=[(1, "Alice", "extra value")],
                ),
                pytest.raises(
                    ValueError, match="No formatter found for column: extra_column."
                ),
            ),
        ],
    )
    @typechecked
    def test_invalid_column_names(
        self,
        columns: list[str],
        df: pd.DataFrame,
        expected_error_context: AbstractContextManager,
    ) -> None:
        """Test missing columns raise an error."""
        with expected_error_context:
            format_and_validate_data(df=df, columns=columns)

    @pytest.mark.parametrize(
        "df, expected_error_context, validating_function",
        [
            (
                pd.DataFrame({Columns.ORDER_COUNT: [None]}),
                pytest.raises(ValueError, match="could not convert string to float: ''"),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.ORDER_COUNT: [""]}),
                pytest.raises(ValueError, match="could not convert string to float: ''"),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.ORDER_COUNT: [-1]}),
                pytest.raises(
                    ValueError,
                    match=(
                        "Values less than or equal to zero found in "
                        f"{Columns.ORDER_COUNT} column: "
                    ),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.ORDER_COUNT: [MAX_ORDER_COUNT + 1]}),
                pytest.raises(
                    ValueError, match=f"Order count exceeds maximum of {MAX_ORDER_COUNT}: "
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [None]}),
                pytest.raises(ValueError, match="could not convert string to float: ''"),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [""]}),
                pytest.raises(ValueError, match="could not convert string to float: ''"),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [-1]}),
                pytest.raises(
                    ValueError,
                    match=(
                        "Values less than or equal to zero found in "
                        f"{Columns.STOP_NO} column: "
                    ),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [1, 1]}),
                pytest.raises(ValueError, match="Duplicate stop numbers found: "),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [1, 2, 4]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(
                        "Stop numbers are not contiguous starting at 1: [1, 2, 4]"
                    ),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [2, 3, 4]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(
                        "Stop numbers are not contiguous starting at 1: [2, 3, 4]"
                    ),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.STOP_NO: [1, 3, 2]}),
                pytest.raises(
                    ValueError, match=re.escape("Stop numbers are not sorted: [1, 3, 2]")
                ),
                _validate_stop_no,
            ),
            (pd.DataFrame({Columns.EMAIL: [""]}), nullcontext(), format_and_validate_data),
            (pd.DataFrame({Columns.PHONE: [""]}), nullcontext(), format_and_validate_data),
            (
                pd.DataFrame({Columns.PROTEIN_OPT_IN: ["Yes", "No", "no", "yes"]}),
                nullcontext(),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.ADDRESS: [None]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.ADDRESS} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.ADDRESS: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.ADDRESS} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.BOX_TYPE: [None]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.BOX_TYPE} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.BOX_TYPE: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.BOX_TYPE} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.DRIVER: [None]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.DRIVER} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.DRIVER: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.DRIVER} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.NAME: [None]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.NAME} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.NAME: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.NAME} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.NEIGHBORHOOD: [None]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.NEIGHBORHOOD} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.NEIGHBORHOOD: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(f"Empty values found in {Columns.NEIGHBORHOOD} column: "),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.PROTEIN_OPT_IN: [""]}),
                pytest.raises(
                    ValueError,
                    match=re.escape(
                        f"Empty values found in {Columns.PROTEIN_OPT_IN} column: "
                    ),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.PROTEIN_OPT_IN: [True]}),
                pytest.raises(
                    ValueError,
                    match=re.escape("Invalid protein opt-in values found: {'True'}"),
                ),
                format_and_validate_data,
            ),
            (
                pd.DataFrame({Columns.PROTEIN_OPT_IN: [1]}),
                pytest.raises(
                    ValueError, match=re.escape("Invalid protein opt-in values found: {'1'}")
                ),
                format_and_validate_data,
            ),
        ],
    )
    @typechecked
    def test_validations(
        self,
        df: pd.DataFrame,
        expected_error_context: AbstractContextManager,
        validating_function: Callable,
    ) -> None:
        """Test validations."""
        with expected_error_context:
            if validating_function == format_and_validate_data:
                format_and_validate_data(df=df, columns=df.columns.to_list())
            else:
                validating_function(df=df)

    @pytest.mark.parametrize(
        "df, expected_warning",
        [
            (
                pd.DataFrame(
                    {
                        Columns.PHONE: (
                            INVALID_NUMBERS
                            + [
                                "+1"
                                + str(
                                    cast(
                                        phonenumbers.PhoneNumber,
                                        phonenumbers.example_number(region_code="US"),
                                    ).national_number
                                )
                            ]
                        )
                    }
                ),
                "Invalid phone numbers found:",
            ),
            (
                pd.DataFrame(
                    {Columns.EMAIL: ["us@them..com", "u@s@them.com", "us@them.com"]}
                ),
                "Invalid email addresses found:\n['us@them..com', 'u@s@them.com']",
            ),
        ],
    )
    @typechecked
    def test_warnings(
        self, df: pd.DataFrame, expected_warning: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Test validations."""
        with caplog.at_level(logging.WARNING):
            format_and_validate_data(df=df, columns=df.columns.to_list())
            assert expected_warning in caplog.text
