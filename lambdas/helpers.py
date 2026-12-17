import contextlib
import logging
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import boto3
import pandas as pd
from duckdb import CatalogException
from timdex_dataset_api.dataset import TIMDEXDataset

from lambdas import errors
from lambdas.config import Config

if TYPE_CHECKING:
    from lambdas.format_input import InputPayload

logger = logging.getLogger(__name__)

CONFIG = Config()


def format_run_date(input_date: str) -> str:
    """Format an input date string into a TIMDEX date string.

    Validate that a supplied date string matches one of our allowed input date formats
    and return a date string matching the TIMDEX date format used in file name and
    index names, YYYY-MM-DD.
    """
    input_date_object = None
    for date_format in CONFIG.VALID_DATE_FORMATS:
        with contextlib.suppress(ValueError):
            input_date_object = datetime.strptime(input_date, date_format).astimezone(UTC)
    if input_date_object:
        return input_date_object.strftime("%Y-%m-%d")
    message = (
        "Input 'run-date' value must be one of the following date string formats: "
        f"{CONFIG.VALID_DATE_FORMATS}. Value provided was '{input_date}'"
    )
    raise ValueError(message)


def generate_harvest_from_date(run_date_string: str) -> str:
    """Return a the provided date string minus one day, used for daily harvests."""
    run_date = datetime.strptime(run_date_string, "%Y-%m-%d").astimezone(UTC)
    harvest_from_date = run_date - timedelta(days=1)
    return harvest_from_date.strftime("%Y-%m-%d")


def generate_index_name(source: str) -> str:
    """Generate a TIMDEX index name following our index naming convention."""
    return f"{source}-{datetime.now(tz=UTC).strftime('%Y-%m-%dt%H-%M-%S')}"


def generate_step_output_filename(
    source: str,
    load_type: str,
    prefix: str,
    step: str,
    sequence: str | None = None,
) -> str:
    """Generate a full TIMDEX file name as used for pipeline files in S3.

    Given a filename prefix, load type (index or delete), step (extract, transform, or
    load), and optional file sequence number, generate a full file name.
    """
    sequence_suffix = f"_{sequence}" if sequence else ""
    if step == "extract":
        file_type = "xml"
        if (
            source in CONFIG.SOURCE_HARVESTER["geo"]
            or source in CONFIG.SOURCE_HARVESTER["browsertrix"]
        ):
            file_type = "jsonl"
    elif load_type == "delete":
        file_type = "txt"
    else:
        file_type = "json"
    return f"{prefix}-to-{load_type}{sequence_suffix}.{file_type}"


def generate_step_output_prefix(input_payload: "InputPayload", step: str) -> str:
    """Generate a TIMDEX file prefix as used for pipeline files in S3.

    Given a source, date string, run type (daily or full), and step (extract,
    transform, or harvest), generate a file prefix.
    """
    return (
        f"{input_payload.source}/{input_payload.source}-{input_payload.run_date}-"
        f"{input_payload.run_type}-{step}ed-records"
    )


def generate_s3_output_uri(input_payload: "InputPayload", step: str) -> str:
    """Generate full S3 output URI for extract work."""
    bucket = CONFIG.timdex_bucket
    output_prefix = generate_step_output_prefix(input_payload, step)
    output_file = generate_step_output_filename(
        input_payload.source, "index", output_prefix, step
    )
    return f"s3://{bucket}/{output_file}"


def get_load_type_and_sequence_from_timdex_filename(
    file_name: str,
) -> tuple[str, str | None]:
    """Given a TIMDEX file name, return the load type and optional sequence number.

    Returns:
        load_type: one of: index, delete
        sequence: zero-padded two digit file sequence number if present, otherwise None
    """
    name_parts = file_name.split(".", maxsplit=1)[0].split("_")
    load_type = name_parts[0].split("-")[-1]
    sequence = name_parts[1] if len(name_parts) > 1 else None
    return (load_type, sequence or None)


def list_s3_files_by_prefix(bucket: str, prefix: str) -> list[str]:
    """List all filenames with the provided prefix in the provided bucket."""
    s3_client = boto3.client("s3")
    paginator = s3_client.get_paginator("list_objects_v2")
    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)
    try:
        s3_files = [s3_object["Key"] for page in pages for s3_object in page["Contents"]]
    except KeyError as error:
        # ruff: noqa: TRY400
        logger.error(
            "No files retrieved from bucket '%s' with prefix '%s'", bucket, prefix
        )
        raise errors.NoFilesError from error
    return s3_files


def dataset_records_exist_for_run(run_id: str) -> bool:
    """Query TIMDEX dataset metadata to confirm records to load and/or delete.

    A "run" is defined by a run-date + run-id, both provided as inputs to this lambda
    invocation provided by the StepFunction.  We are interested only in records where
    action is "index" or "delete".  If zero records exist, or have action "skip" or
    "error", we do not need to perform any load commands.
    """
    td = TIMDEXDataset(location=CONFIG.s3_timdex_dataset_location)

    etl_run_count = td.conn.query(
        """
        select count(*)
        from metadata.records
        where run_id = ?
        and action in ('index','delete')
        """,
        params=[run_id],
    ).fetchall()[0][0]
    return etl_run_count > 0


def get_run_metrics(run_id: str) -> dict:
    """Generate metrics for the TIMDEX ETL run."""
    logger.info(f"Retrieving metrics for run: {run_id}")

    td = TIMDEXDataset(location=CONFIG.s3_timdex_dataset_location)

    # get record metrics
    records_count = td.conn.query(
        """
        select
            count(*)
        from metadata.records
        where run_id = ?
        ;""",
        params=[run_id],
    ).fetchall()[0][0]

    actions_count = pd.DataFrame()
    if records_count > 0:
        actions_count = td.conn.query(
            """
            select
                action,
                count(*) as action_count
            from metadata.records
            where run_id = ?
            group by all
            ;""",
            params=[run_id],
        ).to_df()

    # embeddings
    try:
        embeddings_count = td.conn.query(
            """
            select
                count(*)
            from metadata.current_run_embeddings
            where run_id = ?
            ;""",
            params=[run_id],
        ).fetchall()[0][0]
    except CatalogException as exception:
        logger.warning(exception)
        embeddings_count = 0

    # fulltexts
    try:
        fulltexts_count = td.conn.query(
            """
            select
                count(*)
            from metadata.current_run_fulltexts
            where run_id = ?
            ;""",
            params=[run_id],
        ).fetchall()[0][0]
    except CatalogException as exception:
        logger.warning(exception)
        fulltexts_count = 0

    return {
        "records": {
            "count": records_count,
            "actions": {
                row["action"]: row["action_count"] for _, row in actions_count.iterrows()
            },
        },
        "embeddings": {
            "count": embeddings_count,
        },
        "fulltexts": {
            "count": fulltexts_count,
        },
    }
