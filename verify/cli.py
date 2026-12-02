"""Command line: `python -m verify <command>`.

dump             read a source with the connector's own code and write a dump file
run              compare sources (live, or from dump files) with Snowflake
check-snowflake  connect to Snowflake and list the destination schemas of each connector
"""

import argparse
import json
import os
import sys
import warnings

from . import report
from .runner import ConnectorResult, verify_connector
from .snowflake_side import SnowflakeSide, connect, schema_pattern
from .sources import DumpSource, LiveSource, dump_source, prestart_jvm

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _load_config(path: str) -> dict:
    with open(path) as handle:
        config = json.load(handle)
    snowflake = config.get("snowflake", {})
    extra = snowflake.pop("config_file", None)
    if extra:
        with open(extra) as handle:
            config["snowflake"] = {**json.load(handle), **snowflake}
    return config


def _selected(config: dict, names: list) -> list:
    available = config["connectors"]
    chosen = names or list(available)
    unknown = [n for n in chosen if n not in available]
    if unknown:
        sys.exit(f"unknown connector(s) {unknown}; the config has {sorted(available)}")
    return chosen


def _live(name: str, entry: dict) -> LiveSource:
    module = entry.get("module")
    if not module:
        sys.exit(
            f"connector {name}: set `module` to the path of the DEPLOYED connector.py in the config. "
            "The copy in this repo (<name>/connector.py) is an earlier draft, so it is not used."
        )
    return LiveSource(name, module, entry["source_config"])


def cmd_dump(args, config):
    os.makedirs(args.out, exist_ok=True)
    names = _selected(config, args.connector)
    prestart_jvm([config["connectors"][n]["source_config"] for n in names])
    for name in names:
        source = _live(name, config["connectors"][name])
        source.open()
        try:
            path = os.path.join(args.out, f"{name}.source.json.gz")
            print(f"{name}: wrote {path}", dump_source(source, path, args.max_rows))
        finally:
            source.close()


def cmd_run(args, config):
    results = []
    names = _selected(config, args.connector)
    if not args.dump_dir:
        prestart_jvm([config["connectors"][n]["source_config"] for n in names])
    connection = connect(config["snowflake"])
    try:
        side = SnowflakeSide(connection, config["snowflake"]["database"])
        for name in names:
            entry = config["connectors"][name]
            source = None
            try:
                if args.dump_dir:
                    source = DumpSource(os.path.join(args.dump_dir, f"{name}.source.json.gz"))
                else:
                    source = _live(name, entry)
                source.open()
                options = {**config.get("options", {}), **entry.get("options", {})}
                if args.max_rows:
                    options["max_rows"] = args.max_rows
                results.append(
                    verify_connector(
                        name,
                        entry["connection_schema"],
                        source,
                        side,
                        schema_pattern(entry["connection_schema"]),
                        options,
                    )
                )
            except Exception as error:  # one unreachable source must not hide the other results
                results.append(
                    ConnectorResult(name, error=f"{type(error).__name__}: {str(error)[:300]}")
                )
            finally:
                if source is not None:
                    source.close()
    finally:
        connection.close()
    print(report.to_console(results))
    if args.out:
        os.makedirs(args.out, exist_ok=True)
        with open(os.path.join(args.out, "report.md"), "w") as handle:
            handle.write(report.to_markdown(results))
        with open(os.path.join(args.out, "report.json"), "w") as handle:
            handle.write(report.to_json(results))
        print(f"reports written to {args.out}")
    return report.exit_code(results)


def cmd_check_snowflake(args, config):
    connection = connect(config["snowflake"])
    try:
        side = SnowflakeSide(connection, config["snowflake"]["database"])
        for name in _selected(config, args.connector):
            catalog = side.catalog(schema_pattern(config["connectors"][name]["connection_schema"]))
            schemas = sorted({s for s, _ in catalog})
            print(f"{name}: {len(catalog)} tables in {schemas}")
    finally:
        connection.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m verify", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("command", choices=["dump", "run", "check-snowflake"])
    parser.add_argument(
        "--config", required=True, help="path to the verify config JSON (kept outside the repo)"
    )
    parser.add_argument(
        "--connector",
        action="append",
        default=[],
        help="connector name; repeat for several (default: all)",
    )
    parser.add_argument(
        "--dump-dir", help="run: read sources from dump files in this folder instead of live"
    )
    parser.add_argument(
        "--out", help="dump: folder for dump files; run: folder for report.md and report.json"
    )
    parser.add_argument("--max-rows", type=int, help="largest table to compare row by row")
    args = parser.parse_args(argv)
    warnings.filterwarnings("ignore", category=FutureWarning, module=r"snowflake\..*")
    config = _load_config(args.config)
    if args.command == "dump":
        if not args.out:
            parser.error("dump needs --out")
        return cmd_dump(args, config) or 0
    if args.command == "run":
        return cmd_run(args, config)
    return cmd_check_snowflake(args, config) or 0


if __name__ == "__main__":
    sys.exit(main())
