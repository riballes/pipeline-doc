import argparse
import sys

from pipelinelab import world


def main():
    parser = argparse.ArgumentParser(prog="pipelinelab")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("reset", help="return the lab to a healthy state")
    commands.add_parser("ready", help="check that Airflow has loaded the pipeline")
    commands.add_parser("list", help="list the faults")
    replay = commands.add_parser("replay", help="replay faults and check their evidence")
    replay.add_argument("names", nargs="+", help='fault names, "healthy", or "all"')
    replay.add_argument("--times", type=int, default=1)
    args = parser.parse_args()

    if args.command == "reset":
        world.reset()
        return
    from pipelinelab.faults import FAULTS

    if args.command == "list":
        for f in FAULTS:
            print(f"{f.name:26} {f.kind:12} {f.root_cause}")
        return
    from pipelinelab.runner import Airflow
    from pipelinelab.runner import replay as run

    if args.command == "ready":
        Airflow().call("GET", "")
        return

    names = ["healthy", *(f.name for f in FAULTS)] if args.names == ["all"] else args.names
    results = [run(name) for _ in range(args.times) for name in names]
    print(f"{sum(results)} of {len(results)} runs passed")
    sys.exit(not all(results))


if __name__ == "__main__":
    main()
