import json

import pytest

from verify import readers
from verify.sources import LiveSource


class FakeReader:
    def __init__(self, config):
        self.config = config

    def open(self):
        pass

    def close(self):
        pass

    def columns(self, schema, table):
        return [("ID", "integer"), ("NAME", "varchar"), ("R", "real")]

    def count(self, schema, table):
        return 2

    def rows(self, schema, table, columns, types):
        assert types["R"] == "real"
        return [(1, "a", 1.5), (2, "b", 2.5)]

    def inventory(self):
        return [("FTTEST", "ORDERS"), ("FTTEST", "NOPK"), ("OTHER", "SYSTEM_TABLE")]


@pytest.fixture
def live(tmp_path, monkeypatch):
    module = tmp_path / "connector.py"
    module.write_text(
        "def schema(configuration):\n"
        "    return [{'schema': 'FTTEST', 'table': 'ORDERS', 'primary_key': ['ID']}]\n"
    )
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"host": "x"}))
    monkeypatch.setitem(readers.READERS, "fake", FakeReader)
    source = LiveSource("fake", str(module), str(config))
    source.open()
    return source


def test_tables_and_keys_come_from_the_connectors_public_schema(live):
    (table,) = live.tables()
    assert (table.schema, table.table, table.primary_key) == ("FTTEST", "ORDERS", ["ID"])
    assert table.columns == ["ID", "NAME", "R"]
    assert live.column_types(table) == {"ID": "integer", "NAME": "varchar", "R": "real"}


def test_rows_and_counts_come_from_the_reader(live):
    (table,) = live.tables()
    assert live.count(table) == 2
    assert live.rows(table, ["ID", "NAME", "R"])[0] == (1, "a", 1.5)


def test_inventory_lists_unsynced_tables_only_in_synced_schemas(live):
    # NOPK is in a schema the connector syncs; SYSTEM_TABLE is in a schema it does not touch
    assert live.inventory() == [("FTTEST", "NOPK"), ("FTTEST", "ORDERS")]


def _split_connector(folder, table):
    folder.mkdir()
    (folder / "settings.py").write_text(f"TABLE = {table!r}\n")
    (folder / "connector.py").write_text(
        "from settings import TABLE\n\n"
        "def schema(configuration):\n"
        "    return [{'schema': 'S', 'table': TABLE, 'primary_key': ['ID']}]\n"
    )
    return str(folder / "connector.py")


def test_connectors_split_into_modules_load_without_sharing_sibling_names(tmp_path):
    from verify.sources import _load_module

    first = _split_connector(tmp_path / "a", "FIRST")
    second = _split_connector(tmp_path / "b", "SECOND")
    assert _load_module(first).schema({})[0]["table"] == "FIRST"
    assert _load_module(second).schema({})[0]["table"] == "SECOND"  # not a cached `settings`
