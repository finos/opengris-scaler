import unittest

from scaler.client.object_reference import ObjectReference
from scaler.utility.identifiers import ClientID, ObjectID


class TestObjectReference(unittest.TestCase):
    def test_a_reference_differs_from_every_other_object(self) -> None:
        client_id = ClientID.generate_client_id()
        reference = ObjectReference(name=b"a", size=1, object_id=ObjectID.generate_object_id(client_id))
        same_object = ObjectReference(name=b"b", size=2, object_id=reference.object_id)
        other_object = ObjectReference(name=b"a", size=1, object_id=ObjectID.generate_object_id(client_id))

        self.assertFalse(reference != same_object)
        self.assertTrue(reference != other_object)
        self.assertTrue(reference != "a")


if __name__ == "__main__":
    unittest.main()
