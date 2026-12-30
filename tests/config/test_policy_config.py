import dataclasses
import io
import tempfile
import tomllib
import unittest
from pathlib import Path
from typing import Any, get_args
from unittest.mock import patch

from scaler.config.common.policy import (
    AllocationUnion,
    CapabilityAllocationConfig,
    CapabilityScalingConfig,
    EvenLoadAllocationConfig,
    ScalingUnion,
    StaticManagerConfig,
    StaticScalingConfig,
    VanillaManagerConfig,
    VanillaScalingConfig,
    WaterfallManagerConfig,
    WaterfallScalingConfig,
)
from scaler.config.config_class import ConfigClass
from scaler.config.section.native_worker_manager import NativeWorkerManagerConfig
from scaler.config.section.scheduler import SchedulerConfig
from scaler.entry_points.scaler import ScalerAllConfig
from scaler.scheduler.policies.allocation.capability import CapabilityAllocationPolicy
from scaler.scheduler.policies.allocation.even_load import EvenLoadAllocationPolicy
from scaler.scheduler.policies.scaling.waterfall import WaterfallScalingPolicy
from scaler.scheduler.scheduler import Scheduler
from scaler.utility.identifiers import WorkerManagerID


class TestPolicyConfig(unittest.TestCase):
    def test_tagged_unions(self) -> None:
        self.assertEqual(
            {member._tag: member for member in get_args(AllocationUnion)},
            {"even_load": EvenLoadAllocationConfig, "capability": CapabilityAllocationConfig},
        )
        self.assertEqual(
            {member._tag: member for member in get_args(ScalingUnion)},
            {
                "static": StaticScalingConfig,
                "vanilla": VanillaScalingConfig,
                "waterfall": WaterfallScalingConfig,
                "capability": CapabilityScalingConfig,
            },
        )
        for member in get_args(AllocationUnion) + get_args(ScalingUnion):
            self.assertNotIn("_tag", [field.name for field in dataclasses.fields(member)])
            self.assertTrue(issubclass(member, ConfigClass))

    def test_parameterless_policies(self) -> None:
        for policy in (EvenLoadAllocationConfig(), CapabilityAllocationConfig(), CapabilityScalingConfig()):
            self.assertEqual(dataclasses.fields(policy), ())

    def test_static_defaults_and_global_count(self) -> None:
        self.assertIsNone(StaticScalingConfig().task_concurrency)
        self.assertIsNone(StaticScalingConfig().managers)
        for count in (0, 4):
            self.assertEqual(StaticScalingConfig(task_concurrency=count).task_concurrency, count)

    def test_manager_ids_are_opaque(self) -> None:
        manager_id = "GPU-Pool.eu:West/1"
        static = StaticScalingConfig(managers={manager_id: StaticManagerConfig(task_concurrency=0)})
        vanilla = VanillaScalingConfig(managers={manager_id: VanillaManagerConfig(max_task_concurrency=0)})
        waterfall = WaterfallScalingConfig(managers={manager_id: WaterfallManagerConfig(priority=-1)})
        self.assertEqual(static.managers, {manager_id: StaticManagerConfig(0)})
        self.assertEqual(vanilla.managers, {manager_id: VanillaManagerConfig(0, 0)})
        self.assertEqual(waterfall.managers, {manager_id: WaterfallManagerConfig(-1)})

    def test_static_rejects_global_and_manager_counts_together(self) -> None:
        with self.assertRaises(ValueError):
            StaticScalingConfig(task_concurrency=0, managers={"native": StaticManagerConfig(4)})
        with self.assertRaises(ValueError):
            StaticScalingConfig(task_concurrency=4, managers={})

    def test_invalid_counts(self) -> None:
        invalid_counts: list[Any] = [-1, True, 1.5, "2"]
        for count in invalid_counts:
            with self.subTest(count=count), self.assertRaises(ValueError):
                StaticScalingConfig(task_concurrency=count)
            with self.subTest(count=count), self.assertRaises(ValueError):
                StaticManagerConfig(task_concurrency=count)

    def test_bounds_defaults_and_equal_limits(self) -> None:
        self.assertIsNone(VanillaScalingConfig().managers)
        for manager in (VanillaManagerConfig(), WaterfallManagerConfig(priority=0)):
            self.assertEqual(manager.min_task_concurrency, 0)
            self.assertIsNone(manager.max_task_concurrency)
        self.assertEqual(WaterfallManagerConfig(priority=0, max_task_concurrency=0).max_task_concurrency, 0)
        self.assertEqual(VanillaManagerConfig(4, 4).min_task_concurrency, 4)

    def test_invalid_bounds(self) -> None:
        for minimum, maximum in ((-1, None), (0, -1), (2, 1), (False, 1), (0, True)):
            with self.subTest(minimum=minimum, maximum=maximum), self.assertRaises(ValueError):
                VanillaManagerConfig(minimum, maximum)
            with self.subTest(minimum=minimum, maximum=maximum), self.assertRaises(ValueError):
                WaterfallManagerConfig(1, minimum, maximum)

    def test_required_fields(self) -> None:
        missing: dict[str, Any] = {}
        for config in (StaticManagerConfig, WaterfallManagerConfig, WaterfallScalingConfig):
            with self.subTest(config=config), self.assertRaises(TypeError):
                config(**missing)

    def test_waterfall_requires_managers_and_integer_priority(self) -> None:
        with self.assertRaises(ValueError):
            WaterfallScalingConfig(managers={})
        invalid_priorities: list[Any] = [None, False, 1.5, "1"]
        for priority in invalid_priorities:
            with self.subTest(priority=priority), self.assertRaises(ValueError):
                WaterfallManagerConfig(priority=priority)

    def test_invalid_manager_entries(self) -> None:
        with self.assertRaises(ValueError):
            VanillaScalingConfig(managers={"": VanillaManagerConfig()})
        wrong_manager: Any = VanillaManagerConfig()
        with self.assertRaises(ValueError):
            WaterfallScalingConfig(managers={"native": wrong_manager})


_SCHEDULER_CONFIG = """
[scheduler]
bind_address = "tcp://127.0.0.1:6378"
object_storage_address = "tcp://127.0.0.1:6379"
"""


def _parse(text: str, *args: str) -> SchedulerConfig:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "config.toml"
        path.write_text(_SCHEDULER_CONFIG + text, encoding="utf-8")
        with patch("sys.argv", ["scaler_scheduler", "--config", str(path), *args]):
            return SchedulerConfig.parse("Scaler Scheduler", "scheduler")


def _parse_all(text: str, *args: str) -> ScalerAllConfig:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "config.toml"
        path.write_text(_SCHEDULER_CONFIG + text, encoding="utf-8")
        with patch("sys.argv", ["scaler", str(path), *args]):
            return ScalerAllConfig.parse("scaler", "all", disable_config_flag=True)


_SCHEDULER_ARGV = ["scaler_scheduler", "tcp://127.0.0.1:6378", "-osa", "tcp://127.0.0.1:6379"]


class TestPolicyCLI(unittest.TestCase):
    def test_independent_selectors_without_file(self) -> None:
        for args, allocation, scaling in (
            (list[str](), EvenLoadAllocationConfig(), VanillaScalingConfig()),
            (["--allocation-policy", "capability"], CapabilityAllocationConfig(), VanillaScalingConfig()),
            (["--scaling-policy", "static"], EvenLoadAllocationConfig(), StaticScalingConfig()),
            (
                ["--allocation-policy=capability", "--scaling-policy=static"],
                CapabilityAllocationConfig(),
                StaticScalingConfig(),
            ),
        ):
            with self.subTest(args=args), patch("sys.argv", _SCHEDULER_ARGV + args):
                config = SchedulerConfig.parse("Scaler Scheduler", "scheduler")
                self.assertEqual(config.allocation, allocation)
                self.assertEqual(config.scaling, scaling)

    def test_override_only_one_selector(self) -> None:
        text = 'allocation.policy = "capability"\nscaling.policy = "static"\nscaling.task_concurrency = 3'
        config = _parse(text, "--allocation-policy", "even_load", "-wt", "15", "--no-protected")
        self.assertEqual(config.allocation, EvenLoadAllocationConfig())
        self.assertEqual(config.scaling, StaticScalingConfig(3))
        self.assertEqual(config.worker_timeout_seconds, 15)
        self.assertFalse(config.protected)
        with self.assertRaisesRegex(ValueError, "scaling.*task_concurrency"):
            _parse(text, "--scaling-policy", "vanilla")

    def test_select_before_manager_validation(self) -> None:
        args = ["--scaling-policy", "waterfall"]
        for selector in ("", 'scaling.policy = "vanilla"'):
            with self.subTest(selector=selector):
                text = f'allocation.policy = "capability"\nscaling.managers.local.priority = 2\n{selector}'
                config = _parse(text, *args)
                self.assertEqual(config.allocation, CapabilityAllocationConfig())
                self.assertEqual(config.scaling, WaterfallScalingConfig({"local": WaterfallManagerConfig(2)}))
                section = tomllib.loads(_SCHEDULER_CONFIG + text)["scheduler"]
                self.assertEqual(SchedulerConfig.parse_with_section("Scaler Scheduler", section, argv=args), config)
                self.assertEqual(section, tomllib.loads(_SCHEDULER_CONFIG + text)["scheduler"])

    def test_waterfall_requires_managers(self) -> None:
        with (
            patch("sys.argv", [*_SCHEDULER_ARGV, "--scaling-policy", "waterfall"]),
            self.assertRaisesRegex(ValueError, r"waterfall requires scheduler\.scaling\.managers in TOML"),
        ):
            SchedulerConfig.parse("Scaler Scheduler", "scheduler")

    def test_unknown_selectors_and_combined_launcher(self) -> None:
        for flag in ("--allocation-policy", "--scaling-policy"):
            with self.subTest(flag=flag), patch("sys.stderr", new_callable=io.StringIO) as output:
                with self.assertRaises(SystemExit):
                    _parse("", flag, "unknown")
                self.assertIn(f"argument {flag}: invalid choice", output.getvalue())
                with self.assertRaises(SystemExit):
                    _parse_all("", flag, "capability")
                self.assertIn(f"unrecognized arguments: {flag}", output.getvalue())

    def test_help_only_exposes_selectors(self) -> None:
        with patch("sys.stdout", new_callable=io.StringIO) as output, self.assertRaises(SystemExit) as exit_status:
            _parse("", "--help")
        self.assertEqual(exit_status.exception.code, 0)
        help_text = " ".join(output.getvalue().split())
        self.assertIn("--allocation-policy {even_load,capability}", help_text)
        self.assertIn("--scaling-policy {static,vanilla,waterfall,capability}", help_text)
        self.assertNotRegex(help_text, r"--[\w-]*(manager|concurrency|priority)")


class TestPolicyTOML(unittest.TestCase):
    def test_parse_with_section_reconstructs_policies(self) -> None:
        section = tomllib.loads(
            _SCHEDULER_CONFIG
            + """
            worker_timeout_seconds = 10
            allocation.policy = "capability"
            scaling.policy = "waterfall"
            scaling.managers.local.priority = 2
        """
        )["scheduler"]
        config = SchedulerConfig.parse_with_section("Scaler Scheduler", section, argv=["-wt", "15"])
        self.assertEqual(config.worker_timeout_seconds, 15)
        self.assertEqual(config.allocation, CapabilityAllocationConfig())
        self.assertEqual(config.scaling, WaterfallScalingConfig({"local": WaterfallManagerConfig(2)}))

    def test_waterfall_with_either_allocation(self) -> None:
        waterfall = """
            [scheduler.scaling]
            policy = "waterfall"
            [scheduler.scaling.managers."NAT|local.1"]
            priority = -1
            max-task-concurrency = 4
            [scheduler.scaling.managers.gpu-pool]
            priority = 2
        """
        managers = {"NAT|local.1": WaterfallManagerConfig(-1, 0, 4), "gpu-pool": WaterfallManagerConfig(2)}
        for tag, policy in (("even_load", EvenLoadAllocationPolicy), ("capability", CapabilityAllocationPolicy)):
            with self.subTest(tag=tag), patch("scaler.scheduler.scheduler.get_network_backend_from_env"):
                text = f'allocation.policy = "{tag}"\n' + waterfall
                config = _parse(text)
                self.assertEqual(_parse_all(text).scheduler, config)
                self.assertEqual(config.scaling, WaterfallScalingConfig(managers))
                scheduler = Scheduler(config)
                self.assertIsInstance(scheduler._allocation_policy, policy)
                scaling = scheduler._scaling_policy
                assert isinstance(scaling, WaterfallScalingPolicy)
                self.assertEqual(
                    scaling._rules, {WorkerManagerID.from_string(key): manager for key, manager in managers.items()}
                )

    def test_cli_overrides_unrelated_settings(self) -> None:
        config = _parse('worker_timeout_seconds = 10\nscaling.policy = "static"', "-wt", "15", "--no-protected")
        self.assertEqual(config.worker_timeout_seconds, 15)
        self.assertFalse(config.protected)
        self.assertEqual(config.scaling, StaticScalingConfig())

    def test_capability_is_local_to_each_union(self) -> None:
        config = _parse('allocation.policy = "capability"\nscaling.policy = "capability"')
        self.assertEqual(config.allocation, CapabilityAllocationConfig())
        self.assertEqual(config.scaling, CapabilityScalingConfig())

    def test_defaults(self) -> None:
        for text in ("", "[scheduler.allocation]\n[scheduler.scaling]"):
            with self.subTest(text=text):
                config = _parse(text)
                self.assertEqual(config.allocation, EvenLoadAllocationConfig())
                self.assertEqual(config.scaling, VanillaScalingConfig())
                self.assertEqual(_parse_all(text).scheduler, config)

    def test_vanilla_with_and_without_selector(self) -> None:
        for selector in ("", '[scheduler.scaling]\npolicy = "vanilla"'):
            with self.subTest(selector=selector):
                config = _parse(f"{selector}\n[scheduler.scaling.managers.local]\nmin_task_concurrency = 2")
                self.assertEqual(config.scaling, VanillaScalingConfig({"local": VanillaManagerConfig(2)}))

    def test_static(self) -> None:
        header = '[scheduler.scaling]\npolicy = "static"\n'
        self.assertEqual(_parse(header + "task_concurrency = 3").scaling, StaticScalingConfig(3))
        config = _parse(header + "[scheduler.scaling.managers.local]\ntask_concurrency = 0")
        self.assertEqual(config.scaling, StaticScalingConfig(managers={"local": StaticManagerConfig(0)}))

    def test_invalid_settings(self) -> None:
        for settings, message in (
            ('allocation.policy = "static"', "allocation.*policy"),
            ('allocation.policy = "capability"\nallocation.extra = 1', "allocation.*extra"),
            ('scaling = "static"', "scaling.*table"),
            ("scaling.policy = []", "scaling.*policy"),
            ("scaling.task_concurrency = 1", "scaling.*task_concurrency"),
            ("scaling.managers = []", "managers.*table"),
            ("scaling.managers.local = 1", "local.*table"),
            ("scaling.managers.local.extra = 1", "local.*extra"),
            ("scaling.managers.local.max_task_concurrency = -1", "local.*max_task_concurrency"),
            ('scaling.policy = "waterfall"', "scaling.*managers"),
            ('scaling.policy = "waterfall"\nscaling.managers."NAT|local.1" = {}', r"NAT\|local\.1.*priority"),
            ('scaling.policy = "waterfall"\nscaling.managers.local.priority = "1"', "local.*priority"),
            ('scaling.policy = "static"\nscaling.task_concurrency = 1\nscaling.managers = {}', "not both"),
        ):
            with self.subTest(settings=settings), self.assertRaisesRegex(ValueError, message):
                _parse(settings)

    def test_worker_manager_list(self) -> None:
        config = _parse_all("""
            [[worker_manager]]
            type = "native"
            scheduler_address = "tcp://127.0.0.1:6378"
            worker_manager_id = "local"
        """)
        self.assertEqual([type(manager) for manager in config.worker_managers], [NativeWorkerManagerConfig])
