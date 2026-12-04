import json

from verify.sources import prestart_jvm, primary_key_of


def test_a_table_the_connector_syncs_without_a_key_has_an_empty_primary_key():
    assert primary_key_of({"table": "nopk"}) == []  # schema() leaves "primary_key" out
    assert primary_key_of({"table": "t", "primary_key": None}) == []
    assert primary_key_of({"table": "t", "primary_key": ["id", "n"]}) == ["id", "n"]


def test_prestart_jvm_does_nothing_without_existing_jars(tmp_path):
    config = tmp_path / "c.json"
    config.write_text(json.dumps({"jar_path": str(tmp_path / "missing.jar"), "host": "x"}))
    prestart_jvm([str(config)])  # no jar on disk: must not start (or import) a JVM
