"""Run the simulator from a checkout without installing dependencies."""
import argparse
import json
import sqlite3
import sys

from .audit import audit, snapshot
from .contracts import Refused, decode
from .demo import demo
from .service import HANDLERS
from .store import dispatch, rejection, writable


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", required=True, help="SQLite ledger path")
    commands = cli.add_subparsers(dest="operation", required=True)
    command = commands.add_parser("command", help="apply one journaled operation")
    command.add_argument("action", choices=sorted(HANDLERS))
    command.add_argument("request_id")
    command.add_argument("arguments", help="JSON object or - for standard input")
    commands.add_parser("demo", help="run a reproducible failure and recovery fixture")
    view = commands.add_parser("snapshot", help="read business projections")
    view.add_argument("table", nargs="?")
    commands.add_parser("audit", help="replay the original inputs on a blank database")
    return cli


def main():
    args = parser().parse_args()
    status = 0
    try:
        if args.operation == "snapshot":
            result = snapshot(args.db, args.table)
        elif args.operation == "audit":
            result = audit(args.db, HANDLERS)
            status = int(not result["verified"])
        else:
            with writable(args.db) as connection:
                if args.operation == "demo":
                    result = demo(connection)
                else:
                    text = sys.stdin.read() if args.arguments == "-" else args.arguments
                    journaled = dispatch(connection, HANDLERS, args.request_id, args.action, decode(text))
                    result = decode(journaled)
                    status = 0 if result["ok"] else 2
    except Refused as error:
        result, status = rejection(error), 2
    except (ValueError, sqlite3.Error) as error:
        result, status = {"ok": False, "code": "input_or_storage_error", "detail": str(error)}, 2
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return status


if __name__ == "__main__":
    sys.exit(main())
