from typing import Callable, Dict, Optional, Tuple

class ObjectStorageServer:
    def __init__(self) -> None: ...
    def run(
        self,
        address: str,
        identity: str,
        log_level: str,
        log_format: str,
        logging_paths: Tuple[str, ...],
        tls_cert: Optional[str] = None,
        tls_key: Optional[str] = None,
        on_ready: Optional[Callable[[str], object]] = None,
        telemetry: Optional[Tuple[Dict[str, str], bool]] = None,
        /,
    ) -> None:
        """Serve until a signal handler or on_ready raises. on_ready gets the bound address once the server listens.

        telemetry is None, or the resource attributes and whether the server exports directly.
        """
        ...
