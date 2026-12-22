import unittest

from scaler.config.types.address import AddressConfig
from scaler.protocol.capnp import StateWorker, WorkerState
from scaler.ui.app import WebGUIConfig, WebUIApp


class TestProcessWorkerState(unittest.TestCase):
    def test_active_worker_capabilities_are_unique(self) -> None:
        config = WebGUIConfig(monitor_address=AddressConfig.from_string("tcp://127.0.0.1:6380"))
        app = WebUIApp(config)
        wire_message = StateWorker.from_bytes(
            StateWorker(workerId=b"worker-1", state=WorkerState.active, capabilities=["linux", "gpu", "gpu"]).to_bytes()
        )

        event = app._process_worker_state(wire_message)

        self.assertEqual(app._worker_capabilities["worker-1"], {"gpu", "linux"})
        self.assertEqual(event, {"worker_id": "worker-1", "state": "active", "capabilities": ["gpu", "linux"]})


if __name__ == "__main__":
    unittest.main()
