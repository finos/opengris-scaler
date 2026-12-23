import dataclasses
import unittest
from typing import Any, get_args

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
