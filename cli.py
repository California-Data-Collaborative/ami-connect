"""
CLI for AMI Connect that uses Typer (https://typer.tiangolo.com/) under the hood.

Run from root directory with:

    python cli.py --help

"""

from dataclasses import asdict
from datetime import date, datetime, timedelta
from functools import wraps
import logging
from pprint import pprint
from typing import List
from typing_extensions import Annotated

import typer

from amiadapters.config import AMIAdapterConfiguration
from amiadapters.configuration.base import (
    add_data_quality_check_configurations,
    add_source_configuration,
    get_configuration,
    remove_backfill_configuration,
    remove_data_quality_check_configurations,
    remove_secret_configuration,
    remove_sink_configuration,
    remove_source_configuration,
    update_backfill_configuration,
    update_irrigation_detection_configuration,
    update_metrics_configuration,
    update_notification_configuration,
    update_post_processor_configuration,
    update_secret_configuration,
    update_sink_configuration,
    update_source_configuration,
    update_task_output_configuration,
)
from amiadapters.configuration.env import set_global_aws_profile, set_global_aws_region
from amiadapters.configuration.models import (
    IntermediateOutputType,
    IrrigationDetectionMode,
    MetricsBackendType,
    SinkSecretsBase,
    SourceSecretsBase,
    validate_irrigation_district_override,
)
from amiadapters.configuration.secrets import get_secrets, SecretType
from amiadapters.events.base import EventSubscriber
from amiadapters.outputs.local import LocalTaskOutputController
from amiadapters.outputs.s3 import S3TaskOutputController
from amiadapters.storage.snowflake import (
    IRRIGATION_BACKFILL_WINDOW_DAYS,
    PACIFIC,
    SnowflakeStorageSink,
)

HELP_MESSAGE__PROFILE = "Name of pipeline profile to get configuration for. Expected to match the name of the AWS profile in your AWS credentials file."
ANNOTATION__PROFILE = Annotated[
    str,
    typer.Option(
        help=HELP_MESSAGE__PROFILE,
    ),
]

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)
logging.getLogger("snowflake.connector").setLevel(logging.WARNING)

app = typer.Typer()
# Sub-apps
config_app = typer.Typer(help="Configure the pipeline")
app.add_typer(config_app, name="config")


def sets_environment_from_profile(func):
    """
    Decorator to set environment variables and AWS settings from AWS profile name before running command.

    Any command that accesses secrets or configuration from the database should be decorated with this, and
    it should have the "profile" keyword argument.
    """

    @wraps(func)
    def wrapper(*args, **kwargs):
        if kwargs.get("local") is None:
            set_global_aws_region("us-west-2")
            set_global_aws_profile(kwargs.get("profile"))
        return func(*args, **kwargs)

    return wrapper


@app.command()
@sets_environment_from_profile
def run(
    start_date: Annotated[
        datetime, typer.Option(help="Start date in YYYY-MM-DD format.")
    ] = None,
    end_date: Annotated[
        datetime, typer.Option(help="End date in YYYY-MM-DD format.")
    ] = None,
    org_ids: Annotated[
        list[str],
        typer.Option(
            help="Filter to specified org_ids. Runs all configured orgs by default."
        ),
    ] = None,
    profile: ANNOTATION__PROFILE = None,
    local: Annotated[
        str,
        typer.Option(
            help="Local configuration file that includes secret and non-secret configuration. Used instead of database configuration if specified. Meant for local development."
        ),
    ] = None,
):
    """
    Run AMI API adapters to fetch AMI data, then shape it into generalized format, then store it.
    """
    if local is not None:
        logger.info(f"Loading configuration from local file {local}")
        config = AMIAdapterConfiguration.from_yaml(local, local)
    else:
        logger.info(f"Loading configuration from database using profile {profile}")
        config = AMIAdapterConfiguration.from_database()

    adapters = config.adapters()
    if org_ids:
        adapters = [a for a in adapters if a.org_id in org_ids]

    run_id = f"run-{datetime.now().isoformat()}"

    logger.info(
        f"Running AMI Connect for adapters {", ".join(a.name() for a in adapters)} with parameters start_date={start_date} end_date={end_date}"
    )

    for adapter in adapters:
        start, end = adapter.calculate_extract_range(
            start_date,
            end_date,
            lag=timedelta(days=0),
            # Default two interval of two days if start or end is not specified
            interval=timedelta(days=2),
        )
        logger.info(f"Extracting data for {adapter.name()} from {start} to {end}")
        adapter.extract_and_output(run_id, start, end)
        logger.info(f"Extracted data for {adapter.name()}")

        logger.info(f"Transforming data for {adapter.name()}")
        adapter.transform_and_output(run_id)
        logger.info(f"Transformed data for {adapter.name()}")

        logger.info(f"Loading raw data for {adapter.name()}")
        adapter.load_raw(run_id)
        logger.info(f"Loaded raw data for {adapter.name()}")

        logger.info(f"Loading transformed data for {adapter.name()}")
        adapter.load_transformed(run_id)
        logger.info(f"Loaded transformed data for {adapter.name()}")

        logger.info(f"Executing postprocess data for {adapter.name()}")
        adapter.post_process(run_id, start, end)
        logger.info(f"Executed postprocess data for {adapter.name()}")

    logger.info(f"Finished for {len(adapters)} adapters")


@app.command()
@sets_environment_from_profile
def backfill_leaks(
    org_ids: Annotated[
        list[str],
        typer.Option(help="Org_ids to recompute leaks for."),
    ],
    start_date: Annotated[
        datetime,
        typer.Option(help="First day of leak history to recompute, YYYY-MM-DD."),
    ],
    end_date: Annotated[
        datetime,
        typer.Option(
            help="Last day of leak history to recompute, YYYY-MM-DD. Defaults to today."
        ),
    ] = None,
    profile: ANNOTATION__PROFILE = None,
    local: Annotated[
        str,
        typer.Option(
            help="Local configuration file that includes secret and non-secret configuration. Used instead of database configuration if specified. Meant for local development."
        ),
    ] = None,
):
    """
    Recompute the leaks tables in Snowflake from start_date to end_date, oldest first, without running the rest of the pipeline.
    """
    if start_date is None:
        raise typer.BadParameter("start_date is required")
    if end_date is None:
        end_date = datetime.today()
    if start_date.date() > end_date.date():
        raise typer.BadParameter("start_date must be on or before end_date")

    if local is not None:
        logger.info(f"Loading configuration from local file {local}")
        config = AMIAdapterConfiguration.from_yaml(local, local)
    else:
        logger.info(f"Loading configuration from database using profile {profile}")
        config = AMIAdapterConfiguration.from_database()

    adapters = [a for a in config.adapters() if a.org_id in org_ids]
    run_id = f"backfill-leaks-{datetime.now().isoformat()}"

    for adapter in adapters:
        for sink in adapter.storage_sinks:
            if isinstance(sink, SnowflakeStorageSink):
                sink.backfill_leak_detection(run_id, start_date, end_date)

    logger.info(f"Finished recomputing leaks for {len(adapters)} adapters")


@app.command()
@sets_environment_from_profile
def backfill_irrigation(
    org_ids: Annotated[
        list[str],
        typer.Option(help="Org_ids to recompute irrigation events for."),
    ],
    start_date: Annotated[
        datetime,
        typer.Option(
            help="First day of irrigation history to recompute, YYYY-MM-DD. An event running across this day is recomputed from its stored start, so start at the beginning of the history or on a day no event crosses."
        ),
    ],
    end_date: Annotated[
        datetime,
        typer.Option(
            help="Last day of irrigation history to recompute, YYYY-MM-DD. Defaults to today. Run through today, or at least to 31 days ago: an event crossing the last day stays cut there until a daily run or another backfill covers that boundary."
        ),
    ] = None,
    profile: ANNOTATION__PROFILE = None,
    local: Annotated[
        str,
        typer.Option(
            help="Local configuration file that includes secret and non-secret configuration. Used instead of database configuration if specified. Meant for local development."
        ),
    ] = None,
):
    """
    Recompute the irrigation tables in Snowflake from start_date to end_date, oldest first, without running the rest of the pipeline.
    """
    if start_date is None:
        raise typer.BadParameter("start_date is required")
    if end_date is None:
        end_date = datetime.today()
    if start_date.date() > end_date.date():
        raise typer.BadParameter("start_date must be on or before end_date")

    if local is not None:
        logger.info(f"Loading configuration from local file {local}")
        config = AMIAdapterConfiguration.from_yaml(local, local)
    else:
        logger.info(f"Loading configuration from database using profile {profile}")
        config = AMIAdapterConfiguration.from_database()

    adapters = [a for a in config.adapters() if a.org_id in org_ids]
    unmatched = sorted(set(org_ids) - {a.org_id for a in adapters})
    if unmatched:
        raise typer.BadParameter(f"No configured adapter for org_ids {unmatched}")
    run_id = f"backfill-irrigation-{datetime.now().isoformat()}"

    for adapter in adapters:
        for sink in adapter.storage_sinks:
            if isinstance(sink, SnowflakeStorageSink):
                sink.backfill_irrigation_detection(run_id, start_date, end_date)

    logger.info(f"Finished recomputing irrigation events for {len(adapters)} adapters")


def _irrigation_orgs(org_id: str):
    """
    The org's configured adapter and Snowflake sink, the override of every other org that has
    one configured, and the irrigation detection mode.
    """
    config = AMIAdapterConfiguration.from_database()
    adapters = config.adapters()
    matching = [a for a in adapters if a.org_id == org_id]
    if len(matching) != 1:
        _refuse(f"No configured adapter for org_id {org_id}")
    sinks = [
        s for s in matching[0].storage_sinks if isinstance(s, SnowflakeStorageSink)
    ]
    if len(sinks) != 1:
        _refuse(f"Expected one Snowflake sink for {org_id}, found {len(sinks)}")
    others = {
        a.org_id: a.irrigation_district_override
        for a in adapters
        if a.org_id != org_id and a.irrigation_district_override is not None
    }
    return matching[0], sinks[0], others, config.irrigation_detection_mode()


def _refuse(message: str):
    typer.echo(message, err=True)
    raise typer.Exit(code=1)


@app.command()
@sets_environment_from_profile
def irrigation_profile(
    org_id: Annotated[str, typer.Option(help="Org to describe.")],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Describe an org's readings, to choose a new district's irrigation_district_override.
    Writes nothing.
    """
    adapter, sink, others, _ = _irrigation_orgs(org_id)
    readings = sink.irrigation_reading_profile()
    if not readings["rows"]:
        _refuse(f"No readings for {org_id}")

    typer.echo(f"Readings of {org_id}")
    typer.echo(f"  rows:          {readings['rows']:,}")
    typer.echo(f"  devices:       {readings['devices']:,}")
    typer.echo(f"  first reading: {readings['first_reading']}")
    typer.echo(f"  last reading:  {readings['last_reading']}")
    typer.echo(
        f"  daily coverage: {readings['days_with_readings']:,} of {readings['days_spanned']:,} days "
        f"have readings; median {float(readings['median_devices_per_day']):,.0f} devices a day"
    )
    typer.echo(
        "  reporting interval: "
        + (
            ", ".join(f"{m} min ({share:.1%})" for m, share in readings["intervals"])
            or "unknown"
        )
    )
    typer.echo(
        "  stored UTC offsets: "
        + ", ".join(f"{offset} ({count:,})" for offset, count in readings["offsets"])
    )

    overrides = {org_id: adapter.irrigation_district_override} | others
    percentiles = sink.interval_value_percentiles(list(overrides))
    typer.echo("")
    typer.echo("Interval values above 0, in the unit stored (CF)")
    typer.echo(
        f"  {'org_id':<30}{'P10':>9}{'P50':>9}{'P90':>9}{'P99':>9}{'override':>10}"
    )
    for org, override in overrides.items():
        values = percentiles.get(org)
        columns = (
            "".join(f"{value:>9.2f}" for value in values)
            if values
            else f"{'no readings above 0':>36}"
        )
        typer.echo(
            f"  {org:<30}{columns}{'-' if override is None else f'{override:g}':>10}"
        )


@app.command()
@sets_environment_from_profile
def backfill_irrigation_detection(
    org_id: Annotated[str, typer.Option(help="Org to classify.")],
    override: Annotated[
        float,
        typer.Option(
            help="District override to classify with, a number of CF above 0."
        ),
    ],
    start_date: Annotated[
        datetime,
        typer.Option(
            help="First Pacific day, YYYY-MM-DD. Defaults to the day of the first reading."
        ),
    ] = None,
    end_date: Annotated[
        datetime,
        typer.Option(help="Last Pacific day, YYYY-MM-DD. Defaults to today."),
    ] = None,
    allow_removal: Annotated[
        bool,
        typer.Option(
            "--allow-removal",
            help="Remove stored detection rows of the range whose reading is gone or has lost its value.",
        ),
    ] = False,
    profile: ANNOTATION__PROFILE = None,
):
    """
    Classify a new district's history as irrigation or not, then build its irrigation events.
    Writes the production detection table. Only for a district that nothing else detects yet:
    one without an irrigation_district_override, and not listed in the Snowflake task.
    """
    try:
        validate_irrigation_district_override(org_id, override)
    except ValueError as e:
        _refuse(str(e))
    adapter, sink, others, mode = _irrigation_orgs(org_id)
    if adapter.irrigation_district_override is not None:
        _refuse(
            f"{org_id} already has an irrigation_district_override, so its detection may be running. "
            "Recompute it with the event-resync DAG (recompute_detection), which does not write "
            "beside the daily detection."
        )
    # Until detection is live, the task writes the orgs of its own list, configured here or not.
    # Once it is live the task is suspended and the list goes away.
    if mode != IrrigationDetectionMode.LIVE:
        try:
            detected_by_task = sink.is_detected_by_snowflake_task()
        except Exception as e:
            _refuse(
                f"Could not read the Snowflake task's district list, so cannot tell whether it "
                f"already writes {org_id}'s detection: {e}"
            )
        if detected_by_task:
            _refuse(
                f"{org_id} is listed in IRRIGATION_DISTRICT_OVERRIDES: the Snowflake task already "
                "writes its detection"
            )
    today = datetime.now(PACIFIC).date()
    first_reading_day = sink.first_reading_day()
    if first_reading_day is None:
        _refuse(f"No readings for {org_id}")
    first_day = start_date.date() if start_date else first_reading_day
    last_day = end_date.date() if end_date else today
    if last_day > today:
        _refuse(f"--end-date {last_day} is after today, {today}")
    if first_day > last_day:
        _refuse(f"The first day, {first_day}, is after the last, {last_day}")
    if not sink.count_readings(first_day, last_day):
        _refuse(f"No readings for {org_id} from {first_day} to {last_day}")

    windows = _day_windows(first_day, last_day, IRRIGATION_BACKFILL_WINDOW_DAYS)
    for number, (window_first, window_last) in enumerate(windows, start=1):
        typer.echo(
            f"Detection window {number} of {len(windows)}: {window_first} to {window_last}"
        )
        try:
            typer.echo(
                "  "
                + sink.replace_irrigation_hours(
                    override, window_first, window_last, allow_removal
                )
            )
        except Exception as e:
            done = (
                f"{first_day} to {window_first - timedelta(days=1)} ({number - 1} of {len(windows)} windows)"
                if number > 1
                else "none"
            )
            _refuse(
                f"Failed at {window_first} to {window_last}: {e}\n"
                f"Windows done: {done}. The failed window is unchanged and no events were built.\n"
                "To continue, fix the cause and run the same command again: the windows already done "
                "are rewritten, and the events are built once every window succeeds."
            )

    typer.echo(f"Building irrigation events from {first_day} to {last_day}")
    try:
        sink.backfill_irrigation_detection(
            f"backfill-irrigation-detection-{datetime.now().isoformat()}",
            datetime.combine(first_day, datetime.min.time()),
            datetime.combine(last_day, datetime.min.time()),
        )
    except Exception as e:
        _refuse(
            f"Detection is done, but building the events failed: {e}\n"
            "Run the same command again, or only the events with: "
            f"python cli.py backfill-irrigation --org-ids {org_id} "
            f"--start-date {first_day} --end-date {last_day}"
        )

    overrides = {org_id: override} | others
    shares = sink.irrigation_shares(list(overrides))
    typer.echo("")
    typer.echo("Validation: all detection rows of each district")
    typer.echo(
        f"  {'org_id':<30}{'override':>10}{'hours':>14}{'irrigating':>12}{'at 100 cap':>12}"
    )
    for org, value in overrides.items():
        hours, irrigating, capped = shares.get(org, (0, 0, 0))
        columns = (
            f"{hours:>14,}{irrigating / hours:>12.2%}{capped / hours:>12.2%}"
            if hours
            else f"{'no rows':>14}"
        )
        typer.echo(f"  {org:<30}{value:>10g}{columns}")
    typer.echo("")
    typer.echo(
        f"Next, set the override: python cli.py config update-source {org_id} "
        f"--config irrigation_district_override={override:g}"
    )
    typer.echo(
        "It turns on daily detection only when irrigation_detection_mode is live: see docs/pipeline.md"
    )


def _day_windows(first_day: date, last_day: date, size: int) -> list:
    """first_day..last_day as consecutive (first, last) ranges of at most size days."""
    windows = []
    while first_day <= last_day:
        window_last = min(first_day + timedelta(days=size - 1), last_day)
        windows.append((first_day, window_last))
        first_day = window_last + timedelta(days=1)
    return windows


@app.command()
@sets_environment_from_profile
def download_intermediate_output(
    path: Annotated[
        str,
        typer.Argument(
            help="Path or prefix of path to files for download. If S3, can be anything after the bucket name, e.g. for s3://my-ami-connect-bucket/intermediate_outputs/scheduled__2025-09-15T19:25:00+00:00 you may enter intermediate_outputs/scheduled__2025-09-15T19:25:00+00:00 ."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Download intermediate output file(s) of provided name.
    """
    config = AMIAdapterConfiguration.from_database()

    # This code should not live here. It's copied from the base adapter class and it shouldn't live there either.
    configured_task_output_controller = config.task_output_controller()
    if configured_task_output_controller.type == IntermediateOutputType.LOCAL.value:
        controller = LocalTaskOutputController(
            configured_task_output_controller.output_folder, None
        )
    elif configured_task_output_controller.type == IntermediateOutputType.S3.value:
        controller = S3TaskOutputController(
            configured_task_output_controller.s3_bucket_name,
            "placeholder",
            aws_profile_name=configured_task_output_controller.dev_aws_profile_name,
        )
    else:
        raise ValueError(
            f"Task output configuration with invalid type {configured_task_output_controller.type}"
        )
    controller.download_for_path(path, "./output/", decompress=True)


@app.command()
@sets_environment_from_profile
def read_event_queue(
    name: Annotated[
        str,
        typer.Argument(
            help="Path or prefix of path to files for download. If S3, can be anything after the bucket name, e.g. for s3://my-ami-connect-bucket/intermediate_outputs/scheduled__2025-09-15T19:25:00+00:00 you may enter intermediate_outputs/scheduled__2025-09-15T19:25:00+00:00 ."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Read a message from the given event queue. Helpful for debugging changes to the event publisher system.
    """
    subscriber = EventSubscriber()
    subscriber.print_message_from_queue(name)


########################################################################################
# Config commands
########################################################################################
@config_app.command()
@sets_environment_from_profile
def get(
    show_secrets: Annotated[
        bool,
        typer.Option(
            help="If true, will show secrets in output. Default is false for security reasons."
        ),
    ] = False,
    profile: ANNOTATION__PROFILE = None,
):
    """
    Get configuration from database.
    """
    secrets = get_secrets()
    sources, sinks, pipeline, notifications, backfills = get_configuration(secrets)

    result = {
        "sources": sources,
        "sinks": sinks,
        "pipeline": asdict(pipeline),
        "notifications": notifications,
        "backfills": backfills,
    }
    if show_secrets:
        result["secrets"] = secrets

    pprint(result)


@config_app.command()
@sets_environment_from_profile
def add_source(
    org_id: Annotated[
        str,
        typer.Argument(
            help="Often source's organization name and is used as unique identifier."
        ),
    ],
    type: Annotated[
        str,
        typer.Argument(help="Adapter type."),
    ],
    timezone: Annotated[
        str,
        typer.Argument(
            help="Timezone in which meter read timestamps and other timestamps are represented for this source."
        ),
    ],
    sinks: Annotated[
        List[str],
        typer.Option(
            help="Collection of sink IDs where data from this source should be stored."
        ),
    ] = None,
    # Type-specific configurations
    config: Annotated[
        List[str],
        typer.Option(
            "--config",
            help="Type-specific config as key=value (repeatable)",
        ),
    ] = [],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Adds a new source with provided configuration. Different adapter types require specific configuration
    which you can provide as optional arguments to this command with the repeated "--config my_key=my_value".
    """
    new_source = {}

    if org_id:
        new_source["org_id"] = org_id
    if type:
        new_source["type"] = type
    if timezone:
        new_source["timezone"] = timezone
    new_source["sinks"] = sinks or []

    new_source.update(parse_kv_pairs(config))

    add_source_configuration(new_source)


@config_app.command()
@sets_environment_from_profile
def update_source(
    org_id: Annotated[
        str,
        typer.Argument(
            help="Often source's organization name and is used as unique identifier."
        ),
    ],
    type: Annotated[str, typer.Option(help="Adapter type.")] = None,
    timezone: Annotated[
        str,
        typer.Option(
            help="Timezone in which meter read timestamps and other timestamps are represented for this source."
        ),
    ] = None,
    sinks: Annotated[
        List[str],
        typer.Option(
            help="Collection of sink IDs where data from this source should be stored."
        ),
    ] = None,
    # Type-specific configurations
    config: Annotated[
        List[str],
        typer.Option(
            "--config",
            help="Type-specific config as key=value (repeatable)",
        ),
    ] = [],
    unset: Annotated[
        List[str],
        typer.Option(
            "--unset",
            help="Setting to remove from the source (repeatable). Only irrigation_district_override can be unset.",
        ),
    ] = [],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Adds a new source with provided configuration. Different adapter types require specific configuration
    which you can provide as optional arguments to this command.
    """
    new_sink_configuration = {"org_id": org_id}
    if type is not None:
        new_sink_configuration["type"] = type
    if timezone is not None:
        new_sink_configuration["timezone"] = timezone
    if sinks is not None:
        new_sink_configuration["sinks"] = sinks

    new_sink_configuration.update(parse_kv_pairs(config))

    update_source_configuration(new_sink_configuration, unset)


@config_app.command()
@sets_environment_from_profile
def remove_source(
    org_id: Annotated[
        str,
        typer.Argument(
            help="Often source's organization name and is used as unique identifier."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Remove source from configuration, including all associated configuration.
    """
    remove_source_configuration(org_id)


@config_app.command()
@sets_environment_from_profile
def add_sink(
    id: Annotated[
        str,
        typer.Argument(help="Name of sink used as unique identifier."),
    ],
    type: Annotated[
        str,
        typer.Argument(help="Sink type. Options are: [snowflake]"),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Adds or updates a sink with provided configuration.
    """
    new_sink_configuration = {
        "id": id,
        "type": type,
    }
    update_sink_configuration(new_sink_configuration)


@config_app.command()
@sets_environment_from_profile
def remove_sink(
    id: Annotated[
        str,
        typer.Argument(help="Name of sink that should be removed from pipeline."),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Removes a sink from the pipeline. Sink must not be used by any sources.
    """
    remove_sink_configuration(id)


@config_app.command()
@sets_environment_from_profile
def update_task_output(
    bucket_name: Annotated[
        str,
        typer.Argument(help="Name of S3 bucket used for task output."),
    ],
    dev_profile: Annotated[
        str,
        typer.Argument(
            help="Name of AWS profile used to access AWS credentials during local development."
        ),
    ],
    profile: Annotated[str, typer.Option(help=HELP_MESSAGE__PROFILE)] = None,
):
    """
    Updates task output configuration in database. Assumes you're using S3 task output. Requires all arguments
    because we erase and recreate entire task output configuration when we make this update.
    """
    new_task_output_configuration = {
        "type": "s3",
        "s3_bucket": bucket_name,
        "dev_profile": dev_profile,
        "local_output_path": None,
    }
    update_task_output_configuration(new_task_output_configuration)


@config_app.command()
@sets_environment_from_profile
def update_post_processor(
    should_run: Annotated[
        bool,
        typer.Argument(help="True if post processors should run, else False."),
    ],
    profile: Annotated[str, typer.Option(help=HELP_MESSAGE__PROFILE)] = None,
):
    """
    Toggles post processor "should run" configuration in database.
    """
    update_post_processor_configuration(should_run)


@config_app.command()
@sets_environment_from_profile
def update_irrigation_detection(
    mode: Annotated[
        IrrigationDetectionMode,
        typer.Argument(help="Who writes the irrigation detection table."),
    ],
    profile: Annotated[str, typer.Option(help=HELP_MESSAGE__PROFILE)] = None,
):
    """
    Sets where irrigation detection runs, in database.
    """
    update_irrigation_detection_configuration(mode.value)


@config_app.command()
@sets_environment_from_profile
def update_metrics(
    type: Annotated[
        MetricsBackendType,
        typer.Argument(help="Type of metrics backend to use."),
    ],
    profile: Annotated[str, typer.Option(help=HELP_MESSAGE__PROFILE)] = None,
):
    """
    Updates metrics configuration in database.
    """
    if not type:
        raise typer.BadParameter("type is required")
    config = {"type": type.value}
    update_metrics_configuration(config)


@config_app.command()
@sets_environment_from_profile
def update_backfill(
    org_id: Annotated[
        str,
        typer.Argument(
            help="Often source's organization name and is used as unique identifier."
        ),
    ],
    start_date: Annotated[
        datetime,
        typer.Argument(
            help="Earliest date in range to be backfilled in YYYY-MM-DD format."
        ),
    ],
    end_date: Annotated[
        datetime,
        typer.Argument(
            help="Latest date in range to be backfilled in YYYY-MM-DD format."
        ),
    ],
    interval_days: Annotated[
        int,
        typer.Argument(help="Number of days to extract for each run."),
    ],
    schedule: Annotated[
        str,
        typer.Argument(
            help='Crontab-format schedule for backfill, e.g. "15 * * * *" for every hour at the 15th minute. Put it in quotes.'
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Updates backfill configuration in database. Matches on org_id+start_date+end_date for update, else adds new backfill.
    """
    new_backfill_configuration = {
        "org_id": org_id,
        "start_date": start_date,
        "end_date": end_date,
        "interval_days": interval_days,
        "schedule": schedule,
    }
    update_backfill_configuration(new_backfill_configuration)


@config_app.command()
@sets_environment_from_profile
def remove_backfill(
    org_id: Annotated[
        str,
        typer.Argument(
            help="Often source's organization name and is used as unique identifier."
        ),
    ],
    start_date: Annotated[
        datetime,
        typer.Argument(
            help="Earliest date in range to be backfilled in YYYY-MM-DD format."
        ),
    ],
    end_date: Annotated[
        datetime,
        typer.Argument(
            help="Latest date in range to be backfilled in YYYY-MM-DD format."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Removes backfill configuration in database. Matches on org_id+start_date+end_date.
    """
    remove_backfill_configuration(org_id, start_date, end_date)


@config_app.command()
@sets_environment_from_profile
def update_notification(
    sns_arn: Annotated[
        str,
        typer.Argument(help="Identifies AWS SNS topic used to send notifications."),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Updates notification configuration in database. As of this writing, assumes you have one row for the failure notification SNS arn.
    """
    new_notification_configuration = {
        "event_type": "dag_failure",
        "sns_arn": sns_arn,
    }
    update_notification_configuration(new_notification_configuration)


@config_app.command()
@sets_environment_from_profile
def add_data_quality_checks(
    sink_id: Annotated[
        str,
        typer.Argument(help="Name of sink used as unique identifier."),
    ],
    checks: Annotated[
        List[str],
        typer.Argument(help="Data quality check names that will be added to the sink."),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Adds new data quality checks to the sink.
    """
    new_checks_configuration = {
        "sink_id": sink_id,
        "check_names": checks,
    }
    add_data_quality_check_configurations(new_checks_configuration)


@config_app.command()
@sets_environment_from_profile
def remove_data_quality_checks(
    sink_id: Annotated[
        str,
        typer.Argument(help="Name of sink used as unique identifier."),
    ],
    checks: Annotated[
        List[str],
        typer.Argument(
            help="Data quality check names that will be removed from the sink."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Removes data quality checks from the sink.
    """
    checks_configuration = {
        "sink_id": sink_id,
        "check_names": checks,
    }
    remove_data_quality_check_configurations(checks_configuration)


@config_app.command()
@sets_environment_from_profile
def update_secret(
    secret_name: Annotated[
        str,
        typer.Argument(
            help="Name of source or sink that uses these secrets as specified in the configuration.",
        ),
    ],
    sink_type: Annotated[
        str,
        typer.Option(
            help="Type of sink, e.g. 'snowflake'. Must be specified if secret_type is 'sink'."
        ),
    ] = None,
    source_type: Annotated[
        str,
        typer.Option(
            help="Type of source, e.g. 'subeca'. Must be specified if secret_type is 'source'."
        ),
    ] = None,
    profile: ANNOTATION__PROFILE = None,
    # Type-specific secrets
    secrets: Annotated[
        List[str],
        typer.Option(
            "--secret",
            help="Type-specific secret as key=value (repeatable)",
        ),
    ] = [],
):
    """
    Creates or updates a secret. Matches on secret_type+secret_name for update, else adds new secret.

    An update replaces the stored secret with exactly the fields passed - re-pass any fields you want to keep.
    """
    if not secret_name:
        raise typer.BadParameter("secret_name is required")
    if sink_type and source_type:
        raise typer.BadParameter(
            "Can only specify one of sink_type or source_type, not both."
        )
    if not sink_type and not source_type:
        raise typer.BadParameter("Must specify one of sink_type or source_type.")

    # Set secret type based on which type argument is provided
    secret_type = SecretType.SOURCES.value if source_type else SecretType.SINKS.value

    # Parse the key=value pairs into a dictionary. These are the type-specific secrets.
    new_secrets = parse_kv_pairs(secrets)

    # For large secrets like SSH keys, allow user to pass in path to file instead of raw key
    for key in ["ssh_tunnel_private_key", "ssh_key", "sftp_private_key"]:
        if (
            key in new_secrets
            and "\n" not in new_secrets[key]
            and len(new_secrets[key]) < 500
        ):
            try:
                with open(new_secrets[key], "r") as f:
                    new_secrets[key] = f.read().strip()
            except FileNotFoundError:
                pass  # Assume it's the raw key if file not found

    # Create the appropriate secrets object based on secret type and adapter type
    if secret_type == SecretType.SOURCES.value:
        secrets = SourceSecretsBase.from_dict(source_type, new_secrets)
    else:
        secrets = SinkSecretsBase.from_dict(sink_type, new_secrets)

    update_secret_configuration(secret_type, secret_name, secrets)


@config_app.command()
@sets_environment_from_profile
def remove_secret(
    secret_type: Annotated[
        str,
        typer.Argument(help="Type of secret. Choices: sources, sinks"),
    ],
    secret_name: Annotated[
        str,
        typer.Argument(
            help="Name of source or sink that uses these secrets as specified in the configuration."
        ),
    ],
    profile: ANNOTATION__PROFILE = None,
):
    """
    Removes a secret. Matches on secret_type+secret_name.
    """
    if secret_type not in [SecretType.SOURCES.value, SecretType.SINKS.value]:
        raise typer.BadParameter('secret_type must be one of ["sources", "sinks"]')
    if not secret_name:
        raise typer.BadParameter("secret_name is required")
    remove_secret_configuration(secret_type, secret_name)


def parse_kv_pairs(pairs: List[str]) -> dict:
    """
    Parse a list of key=value pairs into a dictionary, e.g.
        ["key1=value1", "key2=value2"] -> {"key1": "value1", "key2": "value2"}
    """
    result = {}
    for pair in pairs:
        if "=" not in pair:
            raise typer.BadParameter(f"Invalid format '{pair}'. Use key=value.")
        k, v = pair.split("=", 1)
        result[k] = v
    return result


if __name__ == "__main__":
    app()
