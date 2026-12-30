import unittest

from _store import ReplicateConfig


class ReplicateConfigTest(unittest.TestCase):
    def test_nof_ssd_fallback_is_opt_in_per_config(self):
        first = ReplicateConfig()
        second = ReplicateConfig()
        self.assertIs(first.allow_nof_ssd_fallback, False)
        first.allow_nof_ssd_fallback = True
        self.assertIs(first.allow_nof_ssd_fallback, True)
        self.assertIs(second.allow_nof_ssd_fallback, False)
        first.allow_nof_ssd_fallback = False
        self.assertIs(first.allow_nof_ssd_fallback, False)


if __name__ == "__main__":
    unittest.main()
