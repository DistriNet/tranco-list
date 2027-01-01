import importlib
import os
import sys
import tempfile
import types
import unittest


def _load_combined_lists():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)

    if "hashids" not in sys.modules:
        fake_hashids = types.ModuleType("hashids")

        class _Hashids:
            def __init__(self, *args, **kwargs):
                pass

            def encode(self, val):
                return str(val)

            def decode(self, val):
                return (int(val),)

        fake_hashids.Hashids = _Hashids
        sys.modules["hashids"] = fake_hashids

    if "pymongo" not in sys.modules:
        fake_pymongo = types.ModuleType("pymongo")

        class _MongoClient:
            def __init__(self, *args, **kwargs):
                pass

            def __getitem__(self, name):
                return {}

        fake_pymongo.MongoClient = _MongoClient
        sys.modules["pymongo"] = fake_pymongo

    return importlib.import_module("combined_lists")


class CombinedListsHelpersTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cl = _load_combined_lists()

    def test_rescale_rank_handles_single_item_without_zero_division(self):
        self.assertEqual(self.cl.rescale_rank(1, 1, 1, 1000), 1)
        self.assertEqual(self.cl.rescale_rank(1, 0, 1, 1000), 1)
        self.assertEqual(self.cl.rescale_rank(1, 10, 1, 100), 1.0)
        self.assertEqual(self.cl.rescale_rank(10, 10, 1, 100), 100.0)

    def test_count_presence_in_fps_returns_domain_counts_local_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            fp1 = os.path.join(tmp, "a.csv")
            fp2 = os.path.join(tmp, "b.csv")
            with open(fp1, "w", encoding="utf-8") as f:
                f.write("1,example.com\n2,example.org\n")
            with open(fp2, "w", encoding="utf-8") as f:
                f.write("1,example.com\n2,example.net\n")

            prev_s3 = self.cl.USE_S3
            self.cl.USE_S3 = False
            try:
                counts = self.cl.count_presence_in_fps([fp1, fp2], None)
                self.assertEqual(counts, {"example.com": 2, "example.org": 1, "example.net": 1})
                filtered = self.cl.generate_filter_minimum_presence([fp1, fp2], None, 2)
                self.assertEqual(filtered, {"example.com"})
            finally:
                self.cl.USE_S3 = prev_s3

    def test_items_in_any_list_handles_empty_and_local_files(self):
        prev_s3 = self.cl.USE_S3
        self.cl.USE_S3 = False
        try:
            self.assertEqual(self.cl.items_in_any_list([], None), set())
            with tempfile.TemporaryDirectory() as tmp:
                fp1 = os.path.join(tmp, "a.csv")
                fp2 = os.path.join(tmp, "b.csv")
                with open(fp1, "w", encoding="utf-8") as f:
                    f.write("1,alpha.example\n2,beta.example\n")
                with open(fp2, "w", encoding="utf-8") as f:
                    f.write("1,beta.example\n2,gamma.example\n")
                self.assertEqual(
                    self.cl.items_in_any_list([fp1, fp2], None),
                    {"alpha.example", "beta.example", "gamma.example"},
                )
        finally:
            self.cl.USE_S3 = prev_s3


if __name__ == "__main__":
    unittest.main()
