import faulthandler
import logging
import sys
import typing

from scaler.config.defaults import DEFAULT_LOGGING_PATHS
from scaler.utility.logging.utility import LoggingLevel, LogType, detect_log_type, get_logger_info, setup_logger
from scaler.utility.otel import OtelService, configure_otel

logger = logging.getLogger(__name__)

_faulthandler_file: typing.Optional[typing.IO[str]] = None
_crash_dump_stream: typing.IO[str] = sys.stderr


def bootstrap_process(
    log_paths: typing.Tuple[str, ...] = DEFAULT_LOGGING_PATHS,
    logging_config_file: typing.Optional[str] = None,
    logging_level: str = LoggingLevel.INFO.name,
    process_name: str = "scaler",
    otel_service: typing.Optional[OtelService] = None,
) -> None:
    """Configure logging, telemetry when `otel_service` is given, and a fatal-signal crash-dump handler."""
    setup_logger(log_paths, logging_config_file, logging_level, process_name)

    # Read the primary logging location back off the logger itself, rather than off log_paths:
    # setup_logger ignores log_paths in favor of logging_config_file when one is given, so log_paths
    # is not a reliable source of truth for where logging actually ended up.
    _, _, resolved_log_paths = get_logger_info(logging.getLogger("scaler"))
    __enable_faulthandler(resolved_log_paths[0])

    if otel_service is not None:
        configure_otel(otel_service, logging_level)


def get_crash_dump_stream() -> typing.IO[str]:
    """The stream this process writes its crash dumps to: stderr until bootstrap_process() picks the log."""
    return _crash_dump_stream


def __enable_faulthandler(log_path: str) -> None:
    global _crash_dump_stream, _faulthandler_file

    if _faulthandler_file is not None:
        _faulthandler_file.close()
        _faulthandler_file = None
    _crash_dump_stream = sys.stderr

    log_type = detect_log_type(log_path)
    if log_type in {LogType.Stdout, LogType.Stderr}:
        _crash_dump_stream = sys.stdout if log_type == LogType.Stdout else sys.stderr
        faulthandler.enable(file=_crash_dump_stream, all_threads=True)
        logger.info(f"fatal signal crash dumps will be written to {_crash_dump_stream.name}")
        return

    try:
        _crash_dump_stream = _faulthandler_file = open(log_path, "a")
        faulthandler.enable(file=_faulthandler_file, all_threads=True)
        logger.info(f"fatal signal crash dumps will be written to {log_path!r}")
    except OSError:
        faulthandler.enable(all_threads=True)
        logger.info(f"fatal signal crash dumps will be written to stderr (failed to open {log_path!r})")
