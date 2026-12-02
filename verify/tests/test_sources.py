import json

from verify.sources import prestart_jvm


def test_prestart_jvm_does_nothing_without_existing_jars(tmp_path):
    config = tmp_path / "c.json"
    config.write_text(json.dumps({"jar_path": str(tmp_path / "missing.jar"), "host": "x"}))
    prestart_jvm([str(config)])  # no jar on disk: must not start (or import) a JVM
