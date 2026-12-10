import argparse
import json
import sys
from pathlib import Path

from pydantic import ValidationError

from .offline import summarize_trace
from .online import generate_demo_trace


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Work with local trajectory contracts.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("demo-trace", help="Print a synthetic trajectory as JSON.")
    validate = commands.add_parser(
        "validate-trace", help="Validate and summarize a trajectory."
    )
    validate.add_argument("source", help="A UTF-8 JSON file or - for standard input.")
    args = parser.parse_args(argv)

    if args.command == "demo-trace":
        print(generate_demo_trace().model_dump_json(by_alias=True, indent=2))
        return 0

    try:
        document = (
            sys.stdin.read()
            if args.source == "-"
            else Path(args.source).read_text(encoding="utf-8")
        )
        summary = summarize_trace(document)
    except ValidationError as error:
        print(
            error.json(include_input=False, include_context=False, include_url=False),
            file=sys.stderr,
        )
        return 2
    except (OSError, UnicodeError) as error:
        print(f"Could not read trajectory: {error}", file=sys.stderr)
        return 2

    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0
