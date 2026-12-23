import dataclasses
import tempfile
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
from scaler.config.section.worker_manager_union import WorkerManagerUnion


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


@dataclasses.dataclass
class _Policies(ConfigClass):
    allocation: AllocationUnion = dataclasses.field(
        default_factory=EvenLoadAllocationConfig, metadata=dict(discriminator="policy")
    )
    scaling: ScalingUnion = dataclasses.field(
        default_factory=VanillaScalingConfig, metadata=dict(discriminator="policy")
    )


@dataclasses.dataclass
class _FileConfig(ConfigClass):
    scheduler: _Policies = dataclasses.field(default_factory=_Policies, metadata=dict(section="scheduler"))
    worker_managers: list[WorkerManagerUnion] = dataclasses.field(
        default_factory=list, metadata=dict(section="worker_manager", discriminator="type")
    )


def _parse(text: str) -> _FileConfig:
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "config.toml"
        path.write_text(text, encoding="utf-8")
        with patch("sys.argv", ["scaler", "--config", str(path)]):
            return _FileConfig.parse("scaler", "all")


class TestPolicyTOML(unittest.TestCase):
    def test_capability_and_waterfall(self) -> None:
        config = _parse("""
            [scheduler.allocation]
            policy = "capability"
            [scheduler.scaling]
            policy = "waterfall"
            [scheduler.scaling.managers."NAT|local.1"]
            priority = -1
            max-task-concurrency = 4
            [scheduler.scaling.managers.gpu-pool]
            priority = 2
        """)
        self.assertEqual(config.scheduler.allocation, CapabilityAllocationConfig())
        managers = {"NAT|local.1": WaterfallManagerConfig(-1, 0, 4), "gpu-pool": WaterfallManagerConfig(2)}
        self.assertEqual(config.scheduler.scaling, WaterfallScalingConfig(managers))

    def test_capability_is_local_to_each_union(self) -> None:
        config = _parse('[scheduler]\nallocation.policy = "capability"\nscaling.policy = "capability"')
        self.assertEqual(config.scheduler, _Policies(CapabilityAllocationConfig(), CapabilityScalingConfig()))

    def test_defaults(self) -> None:
        for text in ("", "[scheduler]", "[scheduler.allocation]\n[scheduler.scaling]"):
            with self.subTest(text=text):
                self.assertEqual(_parse(text).scheduler, _Policies(EvenLoadAllocationConfig(), VanillaScalingConfig()))

    def test_vanilla_with_and_without_selector(self) -> None:
        for selector in ("", '[scheduler.scaling]\npolicy = "vanilla"'):
            with self.subTest(selector=selector):
                config = _parse(f"{selector}\n[scheduler.scaling.managers.local]\nmin_task_concurrency = 2")
                self.assertEqual(config.scheduler.scaling, VanillaScalingConfig({"local": VanillaManagerConfig(2)}))

    def test_static(self) -> None:
        header = '[scheduler.scaling]\npolicy = "static"\n'
        self.assertEqual(_parse(header + "task_concurrency = 3").scheduler.scaling, StaticScalingConfig(3))
        config = _parse(header + "[scheduler.scaling.managers.local]\ntask_concurrency = 0")
        self.assertEqual(config.scheduler.scaling, StaticScalingConfig(managers={"local": StaticManagerConfig(0)}))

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
                _parse(f"[scheduler]\n{settings}")

    def test_worker_manager_list(self) -> None:
        config = _parse("""
            [[worker_manager]]
            type = "native"
            scheduler_address = "tcp://127.0.0.1:6378"
            worker_manager_id = "local"
        """)
        self.assertEqual([type(manager) for manager in config.worker_managers], [NativeWorkerManagerConfig])
