import unittest

from scaler.protocol.capnp import WorkerManagerCommand
from scaler.worker_manager.desired_concurrency import extract_desired_count


def _make_request(task_concurrency: int, capabilities: set[str]) -> WorkerManagerCommand.DesiredTaskConcurrencyRequest:
    command = WorkerManagerCommand(
        setDesiredTaskConcurrencyRequests=[
            WorkerManagerCommand.DesiredTaskConcurrencyRequest(
                taskConcurrency=task_concurrency, capabilities=sorted(capabilities)
            )
        ]
    )
    round_tripped = WorkerManagerCommand.from_bytes(command.to_bytes())
    return list(round_tripped.setDesiredTaskConcurrencyRequests)[0]


class TestExtractDesiredCount(unittest.TestCase):
    def test_returns_zero_for_empty_requests(self) -> None:
        self.assertEqual(extract_desired_count([], {"cpu"}), 0)

    def test_exact_capability_match(self) -> None:
        request = _make_request(task_concurrency=8, capabilities={"cpu"})
        self.assertEqual(extract_desired_count([request], {"cpu"}), 8)

    def test_subset_capability_match(self) -> None:
        request = _make_request(task_concurrency=3, capabilities={"cpu", "gpu"})
        self.assertEqual(extract_desired_count([request], {"cpu", "gpu", "mem"}), 3)

    def test_empty_capabilities_matches_as_wildcard(self) -> None:
        request = _make_request(task_concurrency=5, capabilities=set())
        self.assertEqual(extract_desired_count([request], {"cpu"}), 5)

    def test_request_with_more_capabilities_than_own_does_not_match(self) -> None:
        request = _make_request(task_concurrency=4, capabilities={"cpu", "gpu"})
        self.assertEqual(extract_desired_count([request], {"cpu"}), 0)

    def test_manager_without_capabilities_serves_only_wildcards(self) -> None:
        wildcard = _make_request(task_concurrency=2, capabilities=set())
        specific = _make_request(task_concurrency=3, capabilities={"gpu"})
        self.assertEqual(extract_desired_count([wildcard, specific], set()), 2)

    def test_returns_zero_when_no_request_matches(self) -> None:
        request = _make_request(task_concurrency=3, capabilities={"gpu"})
        self.assertEqual(extract_desired_count([request], {"cpu"}), 0)

    def test_sums_all_matching_requests(self) -> None:
        wildcard = _make_request(task_concurrency=2, capabilities=set())
        specific = _make_request(task_concurrency=6, capabilities={"cpu"})
        self.assertEqual(extract_desired_count([wildcard, specific], {"cpu"}), 8)

    def test_sums_multiple_matches_excluding_non_matching(self) -> None:
        wildcard = _make_request(task_concurrency=4, capabilities=set())
        matching = _make_request(task_concurrency=3, capabilities={"cpu"})
        non_matching = _make_request(task_concurrency=10, capabilities={"gpu"})
        self.assertEqual(extract_desired_count([wildcard, matching, non_matching], {"cpu"}), 7)
