"""`uv run vigil-eval` entrypoint.

Phase 0 only lists scenario files. Fault injection, scoring and reports arrive in
Phase 9; until then this CLI never produces metrics (CLAUDE.md §2.5).
"""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

DEFAULT_SCENARIOS = Path(__file__).resolve().parents[2] / "scenarios"


def list_scenarios(directory: Path) -> list[str]:
    return sorted(p.name for p in directory.glob("*.yaml"))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="vigil-eval")
    sub = parser.add_subparsers(dest="command", required=True)
    ls = sub.add_parser("list", help="list scenario files")
    ls.add_argument("--dir", type=Path, default=DEFAULT_SCENARIOS)
    sub.add_parser("run", help="run scenarios (not implemented until Phase 9)")
    args = parser.parse_args(argv)

    if args.command == "list":
        names = list_scenarios(args.dir)
        print("\n".join(names) if names else f"no scenarios in {args.dir}")
        return 0
    print("vigil-eval run is not implemented yet (Phase 9).", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
