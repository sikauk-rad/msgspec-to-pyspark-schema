"""Tests for the mapping of date-times onto Spark timestamp types."""

from datetime import datetime, timedelta, timezone
from typing import Annotated

from msgspec import Meta, Struct
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as sqltypes
import pytest

from msgspec_to_pyspark_schema import (
    MSGSpecToPySparkSchemaConfig,
    convert_msgspec_struct_type_to_pyspark_schema,
    convert_msgspec_structs_to_pyspark_df,
)


class Timestamps(Struct, frozen = True, kw_only = True):

    aware: Annotated[datetime, Meta(tz = True)]
    naive: Annotated[datetime, Meta(tz = False)]
    unconstrained: datetime


class Nested(Struct, frozen = True, kw_only = True):

    optional_aware: Annotated[datetime, Meta(tz = True)] | None
    naive_list: list[Annotated[datetime, Meta(tz = False)]]
    optional_unconstrained: datetime | None = None


class AwareAndNaive(Struct, frozen = True, kw_only = True):

    aware: Annotated[datetime, Meta(tz = True)]
    naive: Annotated[datetime, Meta(tz = False)]


def test_constrained_datetimes_follow_their_constraint() -> None:

    """Aware date-times become ``TIMESTAMP``, and naive ones ``TIMESTAMP_NTZ``."""

    schema = convert_msgspec_struct_type_to_pyspark_schema(Timestamps)

    assert isinstance(schema['aware'].dataType, sqltypes.TimestampType)
    assert isinstance(schema['naive'].dataType, sqltypes.TimestampNTZType)


@pytest.mark.parametrize(
    'unconstrained_datetime_type',
    [sqltypes.TimestampType(), sqltypes.TimestampNTZType()],
)
def test_constrained_datetimes_ignore_the_config(
    unconstrained_datetime_type: sqltypes.DataType,
) -> None:

    """The ``tz`` constraint always wins over ``unconstrained_datetime_type``."""

    schema = convert_msgspec_struct_type_to_pyspark_schema(
        Timestamps,
        config = MSGSpecToPySparkSchemaConfig(
            unconstrained_datetime_type = unconstrained_datetime_type,
        ),
    )

    assert isinstance(schema['aware'].dataType, sqltypes.TimestampType)
    assert isinstance(schema['naive'].dataType, sqltypes.TimestampNTZType)


def test_unconstrained_datetimes_follow_the_config() -> None:

    """Unconstrained date-times default to ``TIMESTAMP``, unless configured otherwise."""

    default_schema = convert_msgspec_struct_type_to_pyspark_schema(Timestamps)
    naive_schema = convert_msgspec_struct_type_to_pyspark_schema(
        Timestamps,
        config = MSGSpecToPySparkSchemaConfig(
            unconstrained_datetime_type = sqltypes.TimestampNTZType(),
        ),
    )

    assert isinstance(default_schema['unconstrained'].dataType, sqltypes.TimestampType)
    assert isinstance(naive_schema['unconstrained'].dataType, sqltypes.TimestampNTZType)


def test_datetime_mapping_applies_inside_optionals_and_collections() -> None:
    default_schema = convert_msgspec_struct_type_to_pyspark_schema(Nested)
    naive_schema = convert_msgspec_struct_type_to_pyspark_schema(
        Nested,
        config = MSGSpecToPySparkSchemaConfig(
            unconstrained_datetime_type = sqltypes.TimestampNTZType(),
        ),
    )

    assert default_schema['optional_aware'] == sqltypes.StructField(
        'optional_aware', sqltypes.TimestampType(), True,
    )
    assert default_schema['naive_list'] == sqltypes.StructField(
        'naive_list', sqltypes.ArrayType(sqltypes.TimestampNTZType(), False), False,
    )
    assert default_schema['optional_unconstrained'] == sqltypes.StructField(
        'optional_unconstrained', sqltypes.TimestampType(), True,
    )
    assert naive_schema['optional_unconstrained'] == sqltypes.StructField(
        'optional_unconstrained', sqltypes.TimestampNTZType(), True,
    )


def test_aware_and_naive_datetimes_round_trip(spark: SparkSession) -> None:

    """Aware values keep their instant, and naive values keep their wall-clock time."""

    plus_two = timezone(timedelta(hours = 2))
    df = convert_msgspec_structs_to_pyspark_df(
        [
            AwareAndNaive(
                aware = datetime(2024, 1, 2, 3, 4, 5, tzinfo = plus_two),
                naive = datetime(2024, 1, 2, 3, 4, 5),
            ),
        ],
        spark_session = spark,
    )

    assert isinstance(df.schema['aware'].dataType, sqltypes.TimestampType)
    assert isinstance(df.schema['naive'].dataType, sqltypes.TimestampNTZType)

    # The Spark session is pinned to UTC, so rendering as a string is deterministic.
    row = df.select(
        F.col('aware').cast('string').alias('aware'),
        F.col('naive').cast('string').alias('naive'),
    ).collect()[0]

    assert row.aware == '2024-01-02 01:04:05'
    assert row.naive == '2024-01-02 03:04:05'