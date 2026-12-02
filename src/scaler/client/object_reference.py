import dataclasses

from scaler.utility.identifiers import ObjectID


@dataclasses.dataclass
class ObjectReference:
    name: bytes
    size: int
    object_id: ObjectID

    def __repr__(self) -> str:
        return f"ObjectReference(name={self.name!r}, size={self.size} bytes, id={self.object_id!r})"

    def __hash__(self) -> int:
        return hash(self.object_id)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ObjectReference):
            return NotImplemented

        return self.object_id == other.object_id
