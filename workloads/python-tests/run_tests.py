"""Exercise a small sample module and provide a deliberate failure case."""

import argparse
import unittest

from sample import add


class AdditionTests(unittest.TestCase):
    def test_positive_numbers(self):
        self.assertEqual(add(2, 3), 5)

    def test_negative_number(self):
        self.assertEqual(add(-2, 3), 1)


class DeliberateFailure(unittest.TestCase):
    def test_incorrect_expected_result(self):
        self.assertEqual(add(2, 3), 6)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", nargs="?", choices=("pass", "fail"), default="pass")
    args = parser.parse_args()

    loader = unittest.TestLoader()
    suite = loader.loadTestsFromTestCase(AdditionTests)
    if args.scenario == "fail":
        suite.addTests(loader.loadTestsFromTestCase(DeliberateFailure))
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(0 if result.wasSuccessful() else 1)
