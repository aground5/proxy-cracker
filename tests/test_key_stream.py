import unittest

from proxy_cracker.key_stream import UniqueKeyStream


class TestUniqueKeyStream(unittest.TestCase):
    def test_key_format(self) -> None:
        stream = UniqueKeyStream(start=0, step=1)
        key = stream.next_key()
        self.assertEqual(len(key), 6)
        self.assertTrue(key.isalnum())

    def test_no_repeat_in_sample(self) -> None:
        stream = UniqueKeyStream(start=17, step=5)
        keys = {stream.next_key() for _ in range(5000)}
        self.assertEqual(len(keys), 5000)

    def test_invalid_step_rejected(self) -> None:
        with self.assertRaises(ValueError):
            UniqueKeyStream(start=0, step=62)


if __name__ == "__main__":
    unittest.main()
