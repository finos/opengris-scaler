import logging
from typing import Any, Dict

from scaler.config.section.scheduler import SchedulerConfig
from scaler.scheduler.controllers.mixins import ConfigControllerMixin

logger = logging.getLogger(__name__)


class ConfigController(ConfigControllerMixin):
    def __init__(self, config: SchedulerConfig) -> None:
        self._config: Dict[str, Any] = {}

        for key, value in config.__dict__.items():
            self.update_config(key, value)

    def get_config(self, path: str) -> Any:
        if path not in self._config:
            raise KeyError(f"No such config: `{path}`")

        return self._config[path]

    def update_config(self, path: str, value: Any) -> None:
        # TODO: please add update config message and let config able to handle update config on the fly

        if path not in self._config:
            self._config[path] = value
            logger.info(f"ConfigController: {path} = {value}")
            return

        old_value = self._config[path]
        self._config[path] = value
        logger.info(f"ConfigController: updated `{path}` from `{old_value}` to `{value}`")
