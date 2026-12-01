from typing import Dict, List, Optional

from scaler.protocol import capnp
from scaler.protocol.capnp import ScalingManagerStatus
from scaler.utility.identifiers import WorkerID, WorkerManagerID


def build_scaling_manager_status(
    managed_workers: Dict[WorkerManagerID, List[WorkerID]], worker_manager_details: Optional[List[dict]] = None
) -> ScalingManagerStatus:
    details = worker_manager_details or []
    return capnp.ScalingManagerStatus(
        managedWorkers=[
            capnp.ScalingManagerStatus.Pair(
                workerManagerID=worker_manager_id, workerIDs=[bytes(worker_id) for worker_id in worker_ids]
            )
            for worker_manager_id, worker_ids in managed_workers.items()
        ],
        workerManagerDetails=[
            capnp.ScalingManagerStatus.WorkerManagerDetail(
                workerManagerID=d["worker_manager_id"],
                identity=d["identity"],
                lastSeenSeconds=d["last_seen_seconds"],
                maxTaskConcurrency=d["max_task_concurrency"],
                capabilities=d.get("capabilities", ""),
                pendingWorkers=d.get("pending_workers", 0),
                activeUnits=d.get("active_units", 0),
                pendingUnits=d.get("pending_units", 0),
                drainingUnits=d.get("draining_units", 0),
            )
            for d in details
        ],
    )
