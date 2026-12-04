from typing import Callable, Optional, Tuple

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
        /,
    ) -> None:
        """Serve until a signal handler or on_ready raises. on_ready gets the bound address once the server listens."""
        ...
