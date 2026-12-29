"""Human-readable rendering of plans and reports."""

from __future__ import annotations

import json
from typing import Any

from .report import Action, ObjectResult, RunReport

_SYMBOLS = {
    Action.CREATED: "+",
    Action.PLANNED_CREATE: "+",
    Action.UPDATED: "~",
    Action.PLANNED_UPDATE: "~",
    Action.UNCHANGED: "=",
    Action.READ: "=",
    Action.SKIPPED: "-",
    Action.BLOCKED: "?",
    Action.UNCERTAIN: "!",
}

_SUMMARY = {
    Action.PLANNED_CREATE: "to create",
    Action.PLANNED_UPDATE: "to update",
    Action.BLOCKED: "blocked",
}


def _format(value: Any) -> str:
    text = json.dumps(value, ensure_ascii=False, default=str)
    return text if len(text) <= 200 else text[:197] + "..."


def _details(result: ObjectResult) -> list[str]:
    if result.action is Action.BLOCKED:
        return [f"known after apply: {path}" for path in result.unresolved]
    if result.action in (Action.SKIPPED, Action.UNCERTAIN):
        return [result.reason] if result.reason else []
    lines = []
    created = result.action in (Action.CREATED, Action.PLANNED_CREATE)
    for name, change in result.redacted_changes().items():
        if created:
            lines.append(f"{name}: {_format(change['after'])}")
        else:
            lines += [
                f"{name}:",
                f"  - {_format(change['before'])}",
                f"  + {_format(change['after'])}",
            ]
    return lines


def render_report(report: RunReport) -> str:
    """Render object actions, field differences, errors, and totals."""
    lines = [f"{report.recipe} ({report.mode.value}, {report.status.value})"]
    width = max((len(key) for key in report.objects), default=0)
    for key, result in report.objects.items():
        label = result.action.value.removeprefix("planned_").upper()
        lines.append(f"  {_SYMBOLS[result.action]} {key:<{width}}  {label}")
        lines += [f"      {line}" for line in _details(result)]
    for title, entries in (("Error", report.errors), ("Warning", report.warnings)):
        for entry in entries:
            lines.append(f"  {title}: [{entry.code}] {entry.message}")
    if report.unresolved_outputs:
        lines.append(
            "  Outputs known after apply: " + ", ".join(report.unresolved_outputs)
        )
    counts = [
        f"{report.summary[action.value]} {_SUMMARY.get(action, action.value)}"
        for action in Action
        if action.value in report.summary
    ]
    lines.append("Total: " + (", ".join(counts) or "no objects"))
    return "\n".join(lines) + "\n"


__all__ = ["render_report"]
