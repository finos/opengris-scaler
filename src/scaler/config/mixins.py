import abc
from typing import List, Self


class ConfigType(metaclass=abc.ABCMeta):
    """A base class for composite config values that can be parsed and serialized from/to a string."""

    @classmethod
    @abc.abstractmethod
    def from_string(cls, value: str) -> Self:
        pass

    @abc.abstractmethod
    def __str__(self) -> str:
        pass


class ListConfigType(ConfigType):
    """A ConfigType that holds several names: a string on the command line, a list in a config file."""

    @classmethod
    @abc.abstractmethod
    def from_list(cls, values: List[str]) -> Self:
        pass
