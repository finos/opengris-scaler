import array
from typing import Any

try:
    import soamapi
except ImportError:
    raise ImportError("IBM Spectrum Symphony API not found, please install it with 'pip install soamapi'.")


class SoamMessage(soamapi.Message):
    def __init__(self, payload: bytes = b"") -> None:
        self.__payload = payload

    def set_payload(self, payload: bytes) -> None:
        self.__payload = payload

    def get_payload(self) -> bytes:
        return self.__payload

    def on_serialize(self, stream: Any) -> None:
        payload_array = array.array("b", self.get_payload())
        stream.write_byte_array(payload_array, 0, len(payload_array))

    def on_deserialize(self, stream: Any) -> None:
        self.set_payload(stream.read_byte_array("b"))
