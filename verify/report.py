"""Console, Markdown and JSON output for verification results."""

import json
from dataclasses import asdict
from datetime import datetime, timezone

from .runner import FAIL, PASS, SKIP, WARN

SYMBOL = {PASS: "PASS", FAIL: "FAIL", WARN: "WARN", SKIP: "SKIP"}


def _counts(result) -> dict:
    tally = {PASS: 0, FAIL: 0, WARN: 0, SKIP: 0}
    for table in result.tables:
        tally[table.status] += 1
    return tally


def to_console(results: list) -> str:
    lines = []
    for result in results:
        tally = _counts(result)
        lines.append(
            f"== {result.connector}: {tally[PASS]} pass, {tally[FAIL]} fail, {tally[WARN]} warn, {tally[SKIP]} skip"
        )
        if result.error:
            lines.append(f"  FAIL  could not verify this connector: {result.error}")
        for table in result.tables:
            counts = ""
            if table.source_count is not None:
                counts = f"  src={table.source_count} sf={table.destination_count}"
            lines.append(f"  {SYMBOL[table.status]}  {table.name}{counts}  [{table.mode}]")
            for note in table.notes:
                lines.append(f"        - {note}")
            diff = table.differences
            if diff and not diff.ok:
                for key in diff.missing_in_destination[:3]:
                    lines.append(f"        missing key {key}")
                for key in diff.extra_in_destination[:3]:
                    lines.append(f"        extra key {key}")
                for key, columns in diff.changed[:3]:
                    lines.append(
                        f"        changed key {key}: "
                        + "; ".join(f"{c}: source={a!r} snowflake={b!r}" for c, a, b in columns)
                    )
    return "\n".join(lines)


def to_markdown(results: list, title: str = "Source vs Snowflake verification") -> str:
    stamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    lines = [f"# {title}", "", f"Run at {stamp}", ""]
    lines += ["| Connector | Pass | Fail | Warn | Skip |", "|---|---|---|---|---|"]
    for result in results:
        t = _counts(result)
        lines.append(f"| {result.connector} | {t[PASS]} | {t[FAIL]} | {t[WARN]} | {t[SKIP]} |")
    for result in results:
        if result.error:
            lines += ["", f"**{result.connector} could not be verified:** {result.error}"]
        lines += [
            "",
            f"## {result.connector}",
            "",
            "| Status | Source table | Snowflake table | Source rows | Snowflake rows | Mode |",
            "|---|---|---|---|---|---|",
        ]
        for table in result.tables:
            lines.append(
                f"| {SYMBOL[table.status]} | {table.name} | {table.destination} | "
                f"{'' if table.source_count is None else table.source_count} | "
                f"{'' if table.destination_count is None else table.destination_count} | {table.mode} |"
            )
        for table in result.tables:
            if table.notes or (table.differences and not table.differences.ok):
                lines += ["", f"**{table.name}** ({SYMBOL[table.status]})"]
                lines += [f"- {n}" for n in table.notes]
                diff = table.differences
                if diff and diff.column_difference_counts:
                    lines.append(
                        "- differing columns: "
                        + ", ".join(f"{c} ({n})" for c, n in diff.column_difference_counts.items())
                    )
                if diff:
                    lines += [
                        f"- changed `{k}`: "
                        + "; ".join(f"{c}: source=`{a}` snowflake=`{b}`" for c, a, b in cols)
                        for k, cols in diff.changed[:5]
                    ]
    return "\n".join(lines) + "\n"


def to_json(results: list) -> str:
    return json.dumps([asdict(r) for r in results], indent=2, default=str)


def exit_code(results: list) -> int:
    return 1 if any(r.failed for r in results) else 0
