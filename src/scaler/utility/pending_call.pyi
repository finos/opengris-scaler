from collections.abc import Callable
from typing import Any

def schedule(callable: Callable[[], Any]) -> None: ...
