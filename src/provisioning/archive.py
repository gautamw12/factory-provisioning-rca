import argparse
import json
import sys

from provisioning.objectstore import ObjectStore


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m provisioning.archive",
        description="List or print archived payload objects",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    ls = commands.add_parser("ls", help="list object keys under a prefix")
    ls.add_argument("prefix", nargs="?", default="")
    cat = commands.add_parser("cat", help="print one object as JSON lines")
    cat.add_argument("key")
    args = parser.parse_args()

    store = ObjectStore()
    if args.command == "ls":
        for key in store.list_keys(args.prefix):
            print(key)
        return
    for record in store.get_jsonl(args.key):
        sys.stdout.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
