"""Tests for the pairs of connectors between a client and its agent, and for ``InProcessAgentBridge``.

The tests exercise only the bridge primitives, not a full ClientAgent, and
patch ``scaler.client.agent.bridge._run_sync`` so the sync half of the
connector pair can be driven from plain CPython (no JSPI required).
"""

import asyncio
import concurrent.futures
import gc
import queue
import threading
import unittest
from types import ModuleType
from typing import Any, ContextManager, Coroutine, Dict, List, Optional, Tuple
from unittest.mock import Mock, patch

from typing_extensions import override

from scaler.client.agent import bridge as bridge_module
from scaler.client.agent.bridge import (
    ClientAgentBridge,
    InProcessAgentBridge,
    ThreadAgentBridge,
    _InProcessAsyncConnector,
    _InProcessFuture,
    _InProcessSyncConnector,
    _ThreadSyncConnector,
    create_default_bridge,
)
from scaler.client.agent.client_agent import ClientAgent
from scaler.client.agent.future_manager import ClientFutureManager
from scaler.client.serializer.default import DefaultSerializer
from scaler.config.types.address import AddressConfig, SocketType
from scaler.protocol.capnp import BaseMessage, ClientDisconnect, ClientShutdownResponse
from scaler.utility.identifiers import ClientID

TIMEOUT_SECONDS = 10


class _ImmediateRunSync:
    """Drop-in replacement for ``pyodide.ffi.run_sync`` that drives a coroutine
    to completion on a dedicated event loop the current thread owns.

    Real JSPI suspends the wasm stack while the asyncio loop keeps running on
    the same thread. For unit tests we use a brand-new loop per call so we can
    exercise the sync/async queue handoff without a real JSPI implementation.
    """

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()

    def __call__(self, coro: Any) -> Any:
        return self.loop.run_until_complete(coro)

    def close(self) -> None:
        self.loop.close()


def _patched_run_sync(driver: _ImmediateRunSync) -> ContextManager[_ImmediateRunSync]:
    return patch.object(bridge_module, "_run_sync", driver)


class InProcessConnectorPairTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self._driver = _ImmediateRunSync()
        self._loop = self._driver.loop

    @override
    def tearDown(self) -> None:
        self._driver.close()

    def _make_pair(self) -> Tuple[_InProcessAsyncConnector, _InProcessSyncConnector, List[Any]]:
        incoming, outgoing = asyncio.Queue[Optional[BaseMessage]](), asyncio.Queue[Optional[BaseMessage]]()
        received: List[Any] = []

        async def callback(msg: BaseMessage) -> None:
            received.append(msg)

        async_conn = _InProcessAsyncConnector(
            identity=b"ident", callback=callback, incoming=incoming, outgoing=outgoing
        )
        sync_conn = _InProcessSyncConnector(
            identity=b"ident",
            address=AddressConfig(SocketType.inproc, host="test"),
            incoming=incoming,
            outgoing=outgoing,
        )
        return async_conn, sync_conn, received

    def test_bind_and_connect_are_noops(self) -> None:
        async_conn, _, _ = self._make_pair()
        addr = AddressConfig(SocketType.inproc, host="x")
        self._loop.run_until_complete(async_conn.bind(addr))
        self.assertEqual(async_conn.address, addr)

    def test_sync_send_reaches_async_receive(self) -> None:
        async_conn, sync_conn, _ = self._make_pair()
        msg = ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect)

        with _patched_run_sync(self._driver):
            sync_conn.send(msg)

        got = self._loop.run_until_complete(async_conn.receive())
        self.assertIs(got, msg)

    def test_async_send_reaches_sync_receive(self) -> None:
        async_conn, sync_conn, _ = self._make_pair()
        msg = ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.shutdown)

        self._loop.run_until_complete(async_conn.send(msg, detached=True))

        with _patched_run_sync(self._driver):
            got = sync_conn.receive()

        self.assertIs(got, msg)

    def test_routine_dispatches_to_callback(self) -> None:
        async_conn, sync_conn, received = self._make_pair()
        msg = ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect)

        with _patched_run_sync(self._driver):
            sync_conn.send(msg)

        self._loop.run_until_complete(async_conn.routine())
        self.assertEqual(received, [msg])

    def test_routine_returns_on_sentinel(self) -> None:
        async_conn, _, received = self._make_pair()
        async_conn.destroy()  # pushes a sentinel
        self._loop.run_until_complete(async_conn.routine())
        self.assertEqual(received, [])

    def test_destroy_wakes_pending_reads(self) -> None:
        async_conn, _, _ = self._make_pair()

        async def run() -> Any:
            reader = asyncio.create_task(async_conn.receive())
            await asyncio.sleep(0)  # let the reader park
            async_conn.destroy()
            return await reader

        result = self._loop.run_until_complete(run())
        self.assertIsNone(result)

    def test_sync_send_after_destroy_is_noop(self) -> None:
        _, sync_conn, _ = self._make_pair()
        sync_conn.destroy()
        # Should not attempt to drive the loop.
        sync_conn.send(ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect))


class ThreadConnectorPairTest(unittest.TestCase):
    """The same pair when the agent's event loop runs on its own thread."""

    @override
    def setUp(self) -> None:
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever)
        self._thread.start()
        self.addCleanup(self._stop_loop)

        agent = Mock(spec=ClientAgent)
        agent.get_event_loop.return_value = self._loop

        self._received: List[BaseMessage] = []
        incoming, outgoing = asyncio.Queue[Optional[BaseMessage]](), queue.SimpleQueue[Optional[BaseMessage]]()
        self._agent_half = _InProcessAsyncConnector(
            identity=b"ident", callback=self._on_receive, incoming=incoming, outgoing=outgoing
        )
        self._client_half = _ThreadSyncConnector(identity=b"ident", agent=agent, incoming=incoming, outgoing=outgoing)

    def _stop_loop(self) -> None:
        if self._loop.is_closed():
            return

        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join()
        self._loop.close()

    async def _on_receive(self, message: BaseMessage) -> None:
        self._received.append(message)

    def _run(self, coroutine: Coroutine[Any, Any, None]) -> None:
        asyncio.run_coroutine_threadsafe(coroutine, self._loop).result(TIMEOUT_SECONDS)

    def test_messages_reach_the_agent_in_order(self) -> None:
        messages = [ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect) for _ in range(100)]
        for message in messages:
            self._client_half.send(message)

        for _ in messages:
            self._run(self._agent_half.routine())

        self.assertEqual([id(message) for message in self._received], [id(message) for message in messages])

    def test_an_answer_reaches_the_client(self) -> None:
        answer = ClientShutdownResponse(accepted=True)
        self._run(self._agent_half.send(answer, detached=True))
        self.assertIs(self._client_half.receive(), answer)

    def test_a_client_that_waits_for_an_answer_learns_that_the_agent_ended(self) -> None:
        with concurrent.futures.ThreadPoolExecutor(1) as executor:
            waiting = executor.submit(self._client_half.receive)
            self._loop.call_soon_threadsafe(self._agent_half.destroy)
            self.assertIsNone(waiting.result(TIMEOUT_SECONDS))

    def test_a_message_to_an_agent_that_ended_is_ignored(self) -> None:
        self._stop_loop()
        self._client_half.send(ClientDisconnect(disconnectType=ClientDisconnect.DisconnectType.disconnect))


class InProcessFutureTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        self._driver = _ImmediateRunSync()
        self.addCleanup(self._driver.close)

        self._logged_by_asyncio: List[Dict[str, Any]] = []
        self._driver.loop.set_exception_handler(lambda _, context: self._logged_by_asyncio.append(context))

    def _start(self, coroutine: Coroutine[Any, Any, int]) -> _InProcessFuture[int]:
        future = _InProcessFuture(coroutine)
        ClientFutureManager(DefaultSerializer()).add_agent_future(future, self._driver.loop)
        return future

    def test_waiting_lets_the_event_loop_run_the_coroutine(self) -> None:
        with _patched_run_sync(self._driver):
            self.assertEqual(self._start(asyncio.sleep(0.01, 42)).result(TIMEOUT_SECONDS), 42)
            self.assertIsNone(self._start(asyncio.sleep(0.01, 42)).exception(TIMEOUT_SECONDS))

            with self.assertRaises(TimeoutError):
                self._start(asyncio.sleep(0.1, 42)).result(0.01)

    def test_only_the_caller_gets_an_exception(self) -> None:
        """asyncio would log a second traceback for a future of its own whose exception nobody retrieves."""

        async def fail() -> int:
            await asyncio.sleep(0.01)
            raise ValueError("a defect")

        with _patched_run_sync(self._driver), self.assertRaisesRegex(ValueError, "a defect"):
            self._start(fail()).result(TIMEOUT_SECONDS)

        gc.collect()
        self.assertEqual(self._logged_by_asyncio, [])


class CreateDefaultBridgeTest(unittest.TestCase):
    def test_native_platform_selects_thread_bridge(self) -> None:
        # On any non-emscripten platform the default must be ThreadAgentBridge.
        # We can't fully construct one here without a backend; instead assert
        # that the factory picks the class without attempting to call it.
        with patch.object(bridge_module.sys, "platform", "linux"):
            with patch.object(bridge_module, "ThreadAgentBridge") as mock_cls:
                create_default_bridge(
                    identity=ClientID.generate_client_id(),
                    scheduler_address=AddressConfig(SocketType.tcp, "127.0.0.1", 1),
                    network_backend=object(),  # type: ignore[arg-type]
                    future_manager=object(),  # type: ignore[arg-type]
                    timeout_seconds=10,
                    heartbeat_interval_seconds=1,
                    serializer=object(),  # type: ignore[arg-type]
                )
                mock_cls.assert_called_once()

    def test_emscripten_platform_selects_in_process_bridge(self) -> None:
        with patch.object(bridge_module.sys, "platform", "emscripten"):
            with patch.object(bridge_module, "InProcessAgentBridge") as mock_cls:
                create_default_bridge(
                    identity=ClientID.generate_client_id(),
                    scheduler_address=AddressConfig(SocketType.ws, "host", 1),
                    network_backend=object(),  # type: ignore[arg-type]
                    future_manager=object(),  # type: ignore[arg-type]
                    timeout_seconds=10,
                    heartbeat_interval_seconds=1,
                    serializer=object(),  # type: ignore[arg-type]
                )
                mock_cls.assert_called_once()


class BridgeSurfaceParityTest(unittest.TestCase):
    """Ensure the native and browser bridges expose the same public surface,
    so an implementation drift gets caught here rather than at runtime."""

    def test_both_bridges_implement_the_abstract_methods(self) -> None:
        methods = {"start", "connector", "is_alive", "join", "run_in_agent"}
        for cls in (ThreadAgentBridge, InProcessAgentBridge):
            for name in methods:
                self.assertTrue(hasattr(cls, name), f"{cls.__name__} is missing required bridge method {name!r}")

    def test_both_bridges_are_client_agent_bridges(self) -> None:
        self.assertTrue(issubclass(ThreadAgentBridge, ClientAgentBridge))
        self.assertTrue(issubclass(InProcessAgentBridge, ClientAgentBridge))


class InProcessAgentBridgeStartTest(unittest.TestCase):
    def _make_bridge(self) -> InProcessAgentBridge:
        with patch.object(bridge_module, "ClientAgent") as mock_agent_cls:
            agent = Mock()
            agent._run.return_value = "fake-coro"
            mock_agent_cls.return_value = agent
            return InProcessAgentBridge(
                identity=ClientID.generate_client_id(),
                scheduler_address=AddressConfig(SocketType.ws, "host", 1),
                network_backend=object(),  # type: ignore[arg-type]
                future_manager=object(),  # type: ignore[arg-type]
                timeout_seconds=10,
                heartbeat_interval_seconds=1,
                serializer=object(),  # type: ignore[arg-type]
            )

    def test_start_skips_browser_setup_off_emscripten(self) -> None:
        bridge = self._make_bridge()
        loop = Mock()
        loop.create_task.return_value = object()

        with patch.object(bridge_module.sys, "platform", "linux"):
            with patch.object(bridge_module.asyncio, "get_event_loop", return_value=loop):
                with patch.object(bridge_module, "_install_concurrent_futures_jspi_patch") as install_wait:
                    with patch.object(bridge_module, "_install_time_sleep_jspi_patch") as install_sleep:
                        with patch.object(bridge_module, "_setup_browser_websocket_heartbeat") as setup_hb:
                            bridge.start()

        install_wait.assert_not_called()
        install_sleep.assert_not_called()
        setup_hb.assert_not_called()

    def test_start_installs_browser_setup_on_emscripten(self) -> None:
        bridge = self._make_bridge()
        loop = Mock()
        loop.create_task.return_value = object()

        with patch.object(bridge_module.sys, "platform", "emscripten"):
            with patch.object(bridge_module.asyncio, "get_event_loop", return_value=loop):
                with patch.object(bridge_module, "_install_concurrent_futures_jspi_patch") as install_wait:
                    with patch.object(bridge_module, "_install_time_sleep_jspi_patch") as install_sleep:
                        with patch.object(bridge_module, "_setup_browser_websocket_heartbeat") as setup_hb:
                            bridge.start()

        install_wait.assert_called_once()
        install_sleep.assert_called_once()
        setup_hb.assert_called_once_with(bridge._agent)


class HeartbeatDiagnosticTest(unittest.TestCase):
    """``heartbeat_diagnostic()`` must be safe to call from any environment.

    Notebooks call it on native CPython for debugging too, where ``js_state``
    is ``None``. It must return a plain dict (no JsProxy references) and
    never raise.
    """

    def test_returns_plain_dict_when_no_js_state(self) -> None:
        with patch.object(bridge_module, "_js_heartbeat_state", dict(bridge_module._js_heartbeat_state, js_state=None)):
            snap = bridge_module.heartbeat_diagnostic()
        self.assertIsInstance(snap, dict)
        self.assertIsNone(snap["js"])
        self.assertNotIn("js_state", snap)  # raw JsProxy must not leak

    def test_reads_counters_off_js_state_object(self) -> None:
        # Stand-in for a Pyodide JsProxy: any object with the named
        # attributes works because the helper uses ``getattr`` with a
        # graceful per-field fallback.
        class _FakeJsState:
            fire_count = 7
            send_count = 5
            send_error_count = 2
            last_send_error = "boom"
            last_ws_state = 1
            last_fire_ms = 1234
            last_send_ms = 1230
            install_ms = 1000
            timer_id = 42

        with patch.object(
            bridge_module, "_js_heartbeat_state", dict(bridge_module._js_heartbeat_state, js_state=_FakeJsState())
        ):
            snap = bridge_module.heartbeat_diagnostic()
        self.assertEqual(snap["js"]["fire_count"], 7)
        self.assertEqual(snap["js"]["send_count"], 5)
        self.assertEqual(snap["js"]["send_error_count"], 2)
        self.assertEqual(snap["js"]["last_send_error"], "boom")
        self.assertEqual(snap["js"]["last_ws_state"], 1)


class CheckBrowserRuntimeTest(unittest.TestCase):
    """``check_browser_runtime`` guards ``Client`` against being instantiated
    on an emscripten build that lacks JSPI (where the sync API would
    deadlock). On native platforms it must be a silent no-op."""

    def test_native_platform_is_noop(self) -> None:
        with patch.object(bridge_module.sys, "platform", "linux"):
            bridge_module.check_browser_runtime()  # must not raise

    def test_emscripten_without_jspi_raises(self) -> None:
        import builtins

        real_import = builtins.__import__

        def fake_import(name: str, *args: Any, **kwargs: Any) -> ModuleType:
            if name == "pyodide.ffi" or name.startswith("pyodide"):
                raise ImportError("simulated: no pyodide module")
            return real_import(name, *args, **kwargs)

        with patch.object(bridge_module.sys, "platform", "emscripten"):
            with patch.object(builtins, "__import__", fake_import):
                with self.assertRaises(RuntimeError) as ctx:
                    bridge_module.check_browser_runtime()
        # Error message should mention JSPI so users know what's missing.
        self.assertIn("JSPI", str(ctx.exception))

    def test_emscripten_with_jspi_does_not_raise(self) -> None:
        import types

        fake_ffi = types.ModuleType("pyodide.ffi")
        fake_ffi.run_sync = lambda coro: None  # type: ignore[attr-defined]
        fake_pyodide = types.ModuleType("pyodide")
        fake_pyodide.ffi = fake_ffi  # type: ignore[attr-defined]

        with patch.object(bridge_module.sys, "platform", "emscripten"):
            with patch.dict("sys.modules", {"pyodide": fake_pyodide, "pyodide.ffi": fake_ffi}):
                bridge_module.check_browser_runtime()  # must not raise


if __name__ == "__main__":
    unittest.main()
