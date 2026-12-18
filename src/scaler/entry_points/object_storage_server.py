# PYTHON_ARGCOMPLETE_OK
import logging
import sys

from scaler.config.section import OBJECT_STORAGE_SERVER_SECTION
from scaler.config.section.object_storage_server import ObjectStorageServerConfig
from scaler.object_storage.object_storage_server import ObjectStorageServer
from scaler.utility.logging.utility import get_logger_info
from scaler.utility.process_bootstrap import bootstrap_process
from scaler.utility.telemetry import object_storage_telemetry


def main() -> None:
    oss_config = ObjectStorageServerConfig.parse("Scaler Object Storage Server", OBJECT_STORAGE_SERVER_SECTION)

    bootstrap_process(
        oss_config.logging_config.paths,
        oss_config.logging_config.config_file,
        oss_config.logging_config.level,
        process_name="object_storage_server",
    )

    log_format_str, log_level_str, log_paths = get_logger_info(logging.getLogger("scaler"))

    try:
        ObjectStorageServer().run(
            repr(oss_config.bind_address),
            oss_config.identity,
            log_level_str,
            log_format_str,
            log_paths,
            oss_config.security.tls_cert,
            oss_config.security.tls_key,
            None,
            object_storage_telemetry(oss_config.otlp_endpoint),
        )
    except KeyboardInterrupt:
        sys.exit(0)
