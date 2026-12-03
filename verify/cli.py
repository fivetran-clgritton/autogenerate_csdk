"""Command line: `python -m verify <command>`.

dump             read a source with the connector's own code and write a dump file
run              compare sources (live, or from dump files) with Snowflake
check-snowflake  connect to Snowflake and list the destination schemas of each connector
mutation         insert/update/delete test on two small test tables (see mutation.py); the action
                 is setup, mutate, reset, check-baseline, check-mutated or check-reset. The
                 actions that change the source print their SQL and do nothing without --apply.
strings          create/check/drop one table of text values that look like other types (strings.py)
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


MUTATION_ACTIONS = ("setup", "mutate", "reset", "check-baseline", "check-mutated", "check-reset")


def _load_state(path: str) -> dict:
    try:
        with open(path) as handle:
            return json.load(handle)
    except FileNotFoundError:
        return {}


def _mutation_write(args, config, names):
    from . import mutation as mut
    from .writers import WRITERS

    state = _load_state(args.state)
    prestart_jvm([config["connectors"][n]["source_config"] for n in names])
    failed = False
    for name in names:
        with open(config["connectors"][name]["source_config"]) as handle:
            source_config = json.load(handle)
        writer = WRITERS[name](source_config)
        writer.open()
        try:
            scenario = mut.Scenario(writer, mut.DIALECTS[name], dry_run=not args.apply)
            getattr(scenario, args.action)()
            if args.action == "mutate" and args.apply:
                state[name] = scenario.tag
            print(f"== {name}: {args.action} ({'applied' if args.apply else 'dry run'})")
            for sql in scenario.log:
                print(f"  {sql}")
        except Exception as error:  # one database must not stop the others
            failed = True
            print(f"== {name}: {args.action} FAILED: {type(error).__name__}: {str(error)[:300]}")
        finally:
            writer.close()
    if args.action == "mutate" and args.apply:
        with open(args.state, "w") as handle:
            json.dump(state, handle, indent=1)
    return 1 if failed else 0


def _mutation_check(args, config, names):
    from . import mutation as mut

    phase = args.action.split("-", 1)[1]
    state = _load_state(args.state)
    connection = connect(config["snowflake"])
    exit_code = 0
    try:
        side = SnowflakeSide(connection, config["snowflake"]["database"])
        for name in names:
            dialect = mut.DIALECTS[name]
            schema = config["connectors"][name]["connection_schema"]
            inc = mut.snowflake_rows(side, schema, dialect, dialect.inc)
            full = mut.snowflake_rows(side, schema, dialect, dialect.full)
            if inc is None or full is None:
                print(f"== {name}: {phase}: FAIL the test tables are not in Snowflake yet")
                exit_code = 1
                continue
            if phase == "mutated" and name not in state:
                print(f"== {name}: mutated: FAIL no tag in {args.state}; was `mutate --apply` run?")
                exit_code = 1
                continue
            results = mut.CHECKS[phase](inc, full, dialect.inc, dialect.full, state.get(name, ""))
            counts = mut.summarize(results)
            print(f"== {name}: {phase}: {counts[mut.PASS]} pass, {counts[mut.FAIL]} fail, "
                  f"{counts[mut.KNOWN]} known")
            for item in results:
                if item.status != mut.PASS or args.verbose:
                    note = f"  [{item.detail}]" if item.detail else ""
                    print(f"  {item.status:<5} {item.table}: {item.name}{note}")
            if counts[mut.FAIL]:
                exit_code = 1
    finally:
        connection.close()
    return exit_code


def cmd_mutation(args, config):
    if args.action not in MUTATION_ACTIONS:
        sys.exit(f"mutation needs an action: one of {', '.join(MUTATION_ACTIONS)}")
    names = _selected(config, args.connector)
    if args.action.startswith("check-"):
        return _mutation_check(args, config, names)
    return _mutation_write(args, config, names)


def cmd_strings(args, config):
    from . import strings as strs
    from .writers import WRITERS

    if args.action not in ("setup", "drop", "check"):
        sys.exit("strings needs an action: setup, drop or check")
    names = _selected(config, args.connector)
    failed = False
    if args.action == "check":
        connection = connect(config["snowflake"])
        try:
            side = SnowflakeSide(connection, config["snowflake"]["database"])
            for name in names:
                found = strs.check(
                    side, config["connectors"][name]["connection_schema"], strs.DIALECTS[name]
                )
                if found is None:
                    print(f"== {name}: FAIL the FTSTR table is not in Snowflake yet")
                    failed = True
                    continue
                print(f"== {name}: {sum(f.ok for f in found)} of {len(found)} columns stay text")
                for item in found:
                    print(f"  {'PASS' if item.ok else 'FAIL'}  {item.column}  {item.detail}")
                failed = failed or not all(f.ok for f in found)
        finally:
            connection.close()
        return 1 if failed else 0
    prestart_jvm([config["connectors"][n]["source_config"] for n in names])
    for name in names:
        with open(config["connectors"][name]["source_config"]) as handle:
            source_config = json.load(handle)
        writer = WRITERS[name](source_config)
        writer.open()
        try:
            log = strs.run(args.action, writer, strs.DIALECTS[name], dry_run=not args.apply)
            print(f"== {name}: {args.action} ({'applied' if args.apply else 'dry run'})")
            for sql in log:
                print(f"  {sql}")
        except Exception as error:  # one database must not stop the others
            failed = True
            print(f"== {name}: {args.action} FAILED: {type(error).__name__}: {str(error)[:300]}")
        finally:
            writer.close()
    return 1 if failed else 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m verify", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("command", choices=["dump", "run", "check-snowflake", "mutation", "strings"])
    parser.add_argument("action", nargs="?", help="mutation: " + ", ".join(MUTATION_ACTIONS))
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
    parser.add_argument(
        "--apply", action="store_true", help="mutation: really change the source (default: print)"
    )
    parser.add_argument(
        "--state", default="mutation-state.json", help="mutation: file that keeps each run's tag"
    )
    parser.add_argument("--verbose", action="store_true", help="mutation: also list passing checks")
    args = parser.parse_args(argv)
    warnings.filterwarnings("ignore", category=FutureWarning, module=r"snowflake\..*")
    config = _load_config(args.config)
    if args.command == "dump":
        if not args.out:
            parser.error("dump needs --out")
        return cmd_dump(args, config) or 0
    if args.command == "run":
        return cmd_run(args, config)
    if args.command == "mutation":
        return cmd_mutation(args, config)
    if args.command == "strings":
        return cmd_strings(args, config)
    return cmd_check_snowflake(args, config) or 0


if __name__ == "__main__":
    sys.exit(main())
