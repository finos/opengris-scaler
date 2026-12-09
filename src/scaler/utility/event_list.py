import collections
from typing import Any, Callable, Iterable, Optional, Self, SupportsIndex, TypeVar, Union

from typing_extensions import override

ItemType = TypeVar("ItemType")


class EventList(collections.UserList[ItemType]):
    """A list that emits events when it is modified."""

    def __init__(self, initlist: Optional[Iterable[ItemType]] = None) -> None:
        super().__init__(initlist=initlist)
        self._callbacks = []

    def add_update_callback(self, callback: Callable[["EventList[ItemType]"], None]) -> None:
        self._callbacks.append(callback)

    @override
    def __setitem__(self, i: Union[SupportsIndex, slice], item: Any) -> None:
        super().__setitem__(i, item)
        self._list_updated()

    @override
    def __delitem__(self, i: Union[SupportsIndex, slice]) -> None:
        super().__delitem__(i)
        self._list_updated()

    @override
    def __iadd__(self, other: Iterable[ItemType]) -> Self:
        super().__iadd__(other)
        self._list_updated()
        return self

    @override
    def append(self, item: ItemType) -> None:
        super().append(item)
        self._list_updated()

    @override
    def insert(self, i: SupportsIndex, item: ItemType) -> None:
        super().insert(i, item)
        self._list_updated()

    @override
    def pop(self, i: SupportsIndex = -1) -> ItemType:
        v = super().pop(i)
        self._list_updated()
        return v

    @override
    def remove(self, item: ItemType) -> None:
        super().remove(item)
        self._list_updated()

    @override
    def clear(self) -> None:
        super().clear()
        self._list_updated()

    @override
    def sort(self, /, *args: Any, **kwargs: Any) -> None:
        super().sort(*args, **kwargs)
        self._list_updated()

    @override
    def extend(self, other: Iterable[ItemType]) -> None:
        super().extend(other)
        self._list_updated()

    def _list_updated(self) -> None:
        for callback in self._callbacks:
            callback(self)
