# PYTHON_ARGCOMPLETE_OK
import argparse
import sys
from typing import Any, Dict, List, Type, Union, cast

import argcomplete

from scaler.config.config_class import ConfigClass
from scaler.config.loading import _load_toml, _warn_about_unknown_keys
from scaler.config.section import SECTIONS, WORKER_MANAGER_SECTION
from scaler.config.section.aws_batch_worker_manager import AWSBatchWorkerManagerConfig
from scaler.config.section.aws_ecs_worker_manager import ECSWorkerManagerConfig
from scaler.config.section.aws_eks_worker_manager import EKSWorkerManagerConfig
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.oci_instance_worker_manager import OCIInstanceWorkerManagerConfig
from scaler.config.section.oci_job_worker_manager import OCIJobWorkerManagerConfig
from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig
from scaler.config.section.symphony_worker_manager import SymphonyWorkerManagerConfig
from scaler.utility.event_loop import register_event_loop
from scaler.utility.otel import worker_manager_service
from scaler.utility.process_bootstrap import bootstrap_process

_AnyWorkerManagerConfig = Union[
    NativeWorkerManagerConfig,
    SymphonyWorkerManagerConfig,
    ECSWorkerManagerConfig,
    AWSBatchWorkerManagerConfig,
    ORBAWSEC2WorkerManagerConfig,
    OCIInstanceWorkerManagerConfig,
    OCIJobWorkerManagerConfig,
    EKSWorkerManagerConfig,
]

_TYPE_MAP: Dict[str, Type[ConfigClass]] = {
    NativeWorkerManagerConfig._tag: NativeWorkerManagerConfig,
    SymphonyWorkerManagerConfig._tag: SymphonyWorkerManagerConfig,
    ECSWorkerManagerConfig._tag: ECSWorkerManagerConfig,
    AWSBatchWorkerManagerConfig._tag: AWSBatchWorkerManagerConfig,
    ORBAWSEC2WorkerManagerConfig._tag: ORBAWSEC2WorkerManagerConfig,
    OCIInstanceWorkerManagerConfig._tag: OCIInstanceWorkerManagerConfig,
    OCIJobWorkerManagerConfig._tag: OCIJobWorkerManagerConfig,
    EKSWorkerManagerConfig._tag: EKSWorkerManagerConfig,
}

# This key of a [[worker_manager]] chooses its config class, so it is no field of that class.
TYPE_KEY = "type"


def main() -> None:
    # Build a full parser tree upfront so argcomplete can traverse subcommand-specific
    # options.  This parser is only used for tab completion; actual parsing is done by
    # the config class of the subcommand below.  argcomplete.autocomplete() exits immediately in
    # completion mode and is a no-op otherwise.
    _completion_parser = argparse.ArgumentParser(prog="scaler_worker_manager", add_help=False)
    _subparsers = _completion_parser.add_subparsers(dest="subcommand")
    for _tag, _config_cls in _TYPE_MAP.items():
        _sub = _subparsers.add_parser(_tag, add_help=False)
        _sub.add_argument("--config", "-c")
        _config_cls.configure_parser(_sub)
    argcomplete.autocomplete(_completion_parser)

    # The type's own parser reads its arguments below, once the config file has given their defaults.
    parser = argparse.ArgumentParser(prog="scaler_worker_manager")
    parser.add_argument("type", choices=_TYPE_MAP, help="the type of worker manager to start")
    parser.add_argument("arguments", nargs=argparse.REMAINDER, help="the arguments of the type, see <type> --help")
    args = parser.parse_args()
    wm_type: str = args.type
    argv: List[str] = args.arguments
    config_cls = _TYPE_MAP[wm_type]

    # Load TOML and find the matching [[worker_manager]] entry.
    section_data: Dict[str, Any] = {}
    config_path = config_cls.find_config_path(argv)
    if config_path:
        toml_data = _load_toml(config_path, SECTIONS)
        entries = toml_data.get(WORKER_MANAGER_SECTION, [])
        if isinstance(entries, dict):
            entries = [entries]
        matching = [e for e in entries if e.get(TYPE_KEY) == wm_type]
        if not matching:
            print(f"scaler_worker_manager: no worker manager of type '{wm_type}' found in config", file=sys.stderr)
            sys.exit(1)
        if len(matching) > 1:
            print(
                f"scaler_worker_manager: {len(matching)} worker managers of type '{wm_type}' found in config,"
                " expected exactly one",
                file=sys.stderr,
            )
            sys.exit(1)
        section_data = {key: value for key, value in matching[0].items() if key != TYPE_KEY}
        _warn_about_unknown_keys(WORKER_MANAGER_SECTION, section_data, config_cls)

    wm_config = cast(
        _AnyWorkerManagerConfig, config_cls.parse_with_section("scaler_worker_manager", section_data, argv=argv)
    )

    bootstrap_process(
        wm_config.logging_config.paths,
        wm_config.logging_config.config_file,
        wm_config.logging_config.level,
        process_name=wm_type,
        otel_service=worker_manager_service(
            wm_config.worker_manager_config,
            wm_config.unit_id if isinstance(wm_config, NativeWorkerManagerConfig) else None,
        ),
    )
    register_event_loop(wm_config.worker_config.event_loop)

    if isinstance(wm_config, NativeWorkerManagerConfig):
        from scaler.worker_manager.native.worker_manager import NativeWorkerManager

        NativeWorkerManager(wm_config).run()
    elif isinstance(wm_config, SymphonyWorkerManagerConfig):
        from scaler.worker_manager.proxy.symphony.worker_manager import SymphonyWorkerManager

        SymphonyWorkerManager(wm_config).run()
    elif isinstance(wm_config, ECSWorkerManagerConfig):
        from scaler.worker_manager.cloud.aws_ecs.worker_manager import ECSWorkerManager

        ECSWorkerManager(wm_config).run()
    elif isinstance(wm_config, AWSBatchWorkerManagerConfig):
        from scaler.worker_manager.proxy.aws_batch.worker_manager import AWSBatchWorkerManager

        AWSBatchWorkerManager(wm_config).run()
    elif isinstance(wm_config, ORBAWSEC2WorkerManagerConfig):
        from scaler.worker_manager.cloud.orb_aws_ec2.worker_manager import ORBAWSEC2WorkerManager

        ORBAWSEC2WorkerManager(wm_config).run()
    elif isinstance(wm_config, OCIInstanceWorkerManagerConfig):
        from scaler.worker_manager.cloud.oci.worker_manager import OCIInstanceWorkerManager

        OCIInstanceWorkerManager(wm_config).run()
    elif isinstance(wm_config, OCIJobWorkerManagerConfig):
        from scaler.worker_manager.proxy.oci.worker_manager import OCIJobWorkerManager

        OCIJobWorkerManager(wm_config).run()
    elif isinstance(wm_config, EKSWorkerManagerConfig):
        from scaler.worker_manager.cloud.aws_eks.worker_manager import EKSWorkerManager

        EKSWorkerManager(wm_config).run()


if __name__ == "__main__":
    main()
