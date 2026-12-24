import unittest
from unittest.mock import patch

from scaler.config.common.policy import StaticManagerConfig, StaticScalingConfig
from scaler.config.constants import NO_LIMIT
from scaler.scheduler.policies.scaling.mixins import ScalingPolicy
from scaler.scheduler.policies.scaling.utility import build_set_desired_command
from scaler.scheduler.policies.utility import create_scaling_policy
from scaler.scheduler.types import ClusterState, WorkerManagerInfo
from scaler.utility.identifiers import WorkerManagerID

MAX_TASK_CONCURRENCY = 8


def _desired_task_concurrency(
    policy: ScalingPolicy,
    worker_manager_id: WorkerManagerID = WorkerManagerID(b"manager"),
    max_task_concurrency: int = MAX_TASK_CONCURRENCY,
) -> int:
    info = WorkerManagerInfo(
        manager_id=worker_manager_id,
        max_task_concurrency=max_task_concurrency,
        worker_count=0,
        capabilities=frozenset(),
    )
    commands = policy.get_scaling_commands(
        worker_manager_id=worker_manager_id,
        cluster_state=ClusterState(n_tasks=0, n_workers=0, n_draining_workers=0, managers={worker_manager_id: info}),
    )
    (command,) = commands
    (request,) = command.setDesiredTaskConcurrencyRequests
    return request.taskConcurrency


class TestStaticScalingPolicy(unittest.TestCase):
    def test_default_requests_the_advertised_maximum(self) -> None:
        policy = create_scaling_policy(StaticScalingConfig())
        self.assertEqual(_desired_task_concurrency(policy), MAX_TASK_CONCURRENCY)

    def test_a_zero_capacity_manager_preserves_zero(self) -> None:
        policy = create_scaling_policy(StaticScalingConfig())
        with patch(
            "scaler.scheduler.policies.scaling.static.build_set_desired_command", wraps=build_set_desired_command
        ) as build_command:
            self.assertEqual(_desired_task_concurrency(policy, max_task_concurrency=0), 0)
        build_command.assert_called_once_with([(frozenset(), 0)])

    def test_global_count_includes_zero(self) -> None:
        for count in (3, 0):
            with self.subTest(count=count):
                policy = create_scaling_policy(StaticScalingConfig(task_concurrency=count))
                self.assertEqual(_desired_task_concurrency(policy), count)

    def test_global_count_is_capped_at_the_advertised_maximum(self) -> None:
        policy = create_scaling_policy(StaticScalingConfig(task_concurrency=100))
        self.assertEqual(_desired_task_concurrency(policy), MAX_TASK_CONCURRENCY)

    def test_a_named_manager_gets_its_own_count(self) -> None:
        policy = create_scaling_policy(
            StaticScalingConfig(managers={"native": StaticManagerConfig(3), "ecs": StaticManagerConfig(0)})
        )
        self.assertEqual(_desired_task_concurrency(policy, WorkerManagerID(b"native")), 3)
        self.assertEqual(_desired_task_concurrency(policy, WorkerManagerID(b"ecs")), 0)

    def test_an_unnamed_manager_gets_the_advertised_maximum(self) -> None:
        policy = create_scaling_policy(StaticScalingConfig(managers={"native": StaticManagerConfig(3)}))
        self.assertEqual(_desired_task_concurrency(policy, WorkerManagerID(b"other")), MAX_TASK_CONCURRENCY)

    def test_a_named_count_is_capped_at_the_advertised_maximum(self) -> None:
        policy = create_scaling_policy(StaticScalingConfig(managers={"native": StaticManagerConfig(100)}))
        self.assertEqual(_desired_task_concurrency(policy, WorkerManagerID(b"native")), MAX_TASK_CONCURRENCY)

    def test_a_manager_without_a_limit_gets_the_count(self) -> None:
        """An advertised NO_LIMIT does not cap a count."""
        policy = create_scaling_policy(StaticScalingConfig(task_concurrency=3))
        self.assertEqual(_desired_task_concurrency(policy, WorkerManagerID(b"other"), max_task_concurrency=NO_LIMIT), 3)
        policy = create_scaling_policy(StaticScalingConfig(managers={"native": StaticManagerConfig(5)}))
        self.assertEqual(
            _desired_task_concurrency(policy, WorkerManagerID(b"native"), max_task_concurrency=NO_LIMIT), 5
        )

    def test_a_manager_without_a_limit_needs_a_count(self) -> None:
        """An unlimited manager without a count gets no command and an error in the log, not an exception."""
        policy = create_scaling_policy(StaticScalingConfig(managers={"native": StaticManagerConfig(3)}))
        other = WorkerManagerID(b"other")
        info = WorkerManagerInfo(
            manager_id=other, max_task_concurrency=NO_LIMIT, worker_count=0, capabilities=frozenset()
        )
        cluster_state = ClusterState(n_tasks=0, n_workers=0, n_draining_workers=0, managers={other: info})
        with self.assertLogs("scaler.scheduler.policies.scaling.static", level="ERROR"):
            self.assertEqual(policy.get_scaling_commands(worker_manager_id=other, cluster_state=cluster_state), [])
        self.assertEqual(
            _desired_task_concurrency(policy, WorkerManagerID(b"native"), max_task_concurrency=NO_LIMIT), 3
        )

    def test_blank_manager_id_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "worker manager ID"):
            StaticScalingConfig(managers={" ": StaticManagerConfig(4)})
