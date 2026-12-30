"""stockcdc pipeline | chaos | report"""

import argparse
import json
import sys

from stockcdc.config import Settings


def main() -> None:
    parser = argparse.ArgumentParser(prog="stockcdc", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("connect", help="register the Debezium connector")
    commands.add_parser("pipeline", help="run Kafka -> bronze -> silver -> gold until stopped")
    shop = commands.add_parser("shop", help="run the shop simulator against Postgres")
    chaos = commands.add_parser("chaos", help="run everything, break it on purpose and compare every row")
    for p in (shop, chaos):
        p.add_argument("--hours", type=float, default=240, help="business hours to simulate")
        p.add_argument("--pace", type=float, default=10, help="business minutes per real second")
        p.add_argument("--skus", type=int, default=120)
        p.add_argument("--seed", type=int, default=7)
    chaos.add_argument("--no-faults", action="store_true")
    chaos.add_argument("--no-rebuild", action="store_true")
    commands.add_parser("report", help="write results/summary.md from results/metrics.json")
    args = parser.parse_args()
    settings = Settings()

    if args.command == "connect":
        from stockcdc import connector
        from stockcdc.contracts import load_contracts
        connector.register(settings, list(load_contracts(settings.contracts)))
    elif args.command == "pipeline":
        from stockcdc.pipeline import run
        from stockcdc.spark import session
        run(settings, session(settings))
    elif args.command == "shop":
        from stockcdc.simulator import Shop
        shop_run = Shop(settings.pg_dsn, skus=args.skus, seed=args.seed)
        shop_run.run(args.hours, args.pace)
        shop_run.close_with_marker()
    elif args.command == "chaos":
        from stockcdc import chaos as experiment
        from stockcdc.report import write_report
        result = experiment.run_chaos(settings, args.hours, args.pace, args.skus, args.seed, not args.no_faults)
        experiment.save(result, settings.results)
        if not args.no_rebuild:
            print("rebuilding the whole lake from Kafka", flush=True)
            result["rebuild"] = experiment.run_rebuild(settings)
        experiment.save(result, settings.results)
        write_report(settings)
        failures = experiment.problems(result)
        print("\n".join(failures) or "every row matches Postgres")
        sys.exit(1 if failures else 0)
    elif args.command == "report":
        from stockcdc.report import write_report
        write_report(settings)
        print(json.dumps(json.loads((settings.results / "metrics.json").read_text())["freshness"]))


if __name__ == "__main__":
    main()
