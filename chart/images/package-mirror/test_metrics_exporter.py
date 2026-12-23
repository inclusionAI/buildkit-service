import pathlib
import tempfile
import unittest


TEMPLATE = pathlib.Path(__file__).parents[2] / "templates" / "package-mirror-configmap.yaml"


def load_exporter():
    lines = TEMPLATE.read_text().splitlines()
    start = lines.index("  metrics-exporter.py: |") + 1
    end = lines.index("  # Generic high-water cache janitor, used by sidecars for cache backends that")
    source = "\n".join(line[4:] if line.startswith("    ") else line for line in lines[start:end])
    namespace = {"__name__": "metrics_exporter_test"}
    exec(compile(source, "metrics-exporter.py", "exec"), namespace)
    return namespace


class AptLogTests(unittest.TestCase):
    def test_apt_and_apk_counters_are_split_and_errors_are_requests(self):
        exporter = load_exporter()
        with tempfile.TemporaryDirectory() as directory:
            log = pathlib.Path(directory) / "apt-cacher.log"
            log.write_text(
                "1|O|100|client|http://deb.example/debian/pkg.deb\n"
                "2|I|80|client|http://deb.example/debian/pkg.deb\n"
                "3|O|70|client|http://dl.example/alpine/v3.20/pkg.apk\n"
                "4|I|60|client|http://dl.example/alpine/v3.20/pkg.apk\n"
                "5|E|42|client|http://dl.example/alpine/v3.20/APKINDEX.tar.gz\n"
            )
            exporter["APT_LOG"] = str(log)
            exporter["_DIR_CACHE"].clear()
            parsed, counters = exporter["parse_apt"]()

        self.assertEqual(parsed, 1)
        self.assertEqual(counters["apt-yum"], {
            "out": 1, "misses": 1, "errors": 0, "bytes_in": 80, "bytes_out": 100,
        })
        self.assertEqual(counters["apk"], {
            "out": 1, "misses": 1, "errors": 1, "bytes_in": 60, "bytes_out": 70,
        })


if __name__ == "__main__":
    unittest.main()
