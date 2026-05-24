from __future__ import annotations

import argparse
import cProfile
import io
import os
import pstats
import re
from pathlib import Path


ALLOWED_NON_PROD_ENVIRONMENTS = {
    "benchmark",
    "bench",
    "ci",
    "dev",
    "development",
    "local",
    "loadtest",
    "load-test",
    "nonprod",
    "non-prod",
    "nonproduction",
    "non-production",
    "perf",
    "performance",
    "qa",
    "sandbox",
    "stage",
    "staging",
    "test",
    "testing",
    "uat",
}
ALLOWED_NON_PROD_PREFIXES = (
    "benchmark-",
    "bench-",
    "ci-",
    "dev-",
    "development-",
    "local-",
    "loadtest-",
    "load-test-",
    "nonprod-",
    "non-prod-",
    "nonproduction-",
    "non-production-",
    "perf-",
    "performance-",
    "qa-",
    "sandbox-",
    "stage-",
    "staging-",
    "test-",
    "testing-",
    "uat-",
)
PROD_LIKE_ENVIRONMENT_TOKENS = {"live", "prd", "prod", "production"}
PROD_LIKE_ENVIRONMENT_VALUES = PROD_LIKE_ENVIRONMENT_TOKENS | {
    "preprod",
    "pre-prod",
    "preproduction",
    "pre-production",
}


def normalize_environment(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", str(value or "").strip().lower()).strip("-")


def validate_non_production_environment(value: str) -> str:
    environment = normalize_environment(value)
    if not environment:
        raise SystemExit("--environment is required and must name an explicit non-production environment.")

    if environment in PROD_LIKE_ENVIRONMENT_VALUES:
        raise SystemExit(
            f"Refusing to profile against production-like environment '{value}'. "
            "Use a local, dev, test, QA, staging, sandbox, CI, perf, or non-prod environment."
        )

    if environment.startswith(("nonprod", "non-prod", "nonproduction", "non-production")):
        return environment

    tokens = set(environment.split("-"))
    if tokens & PROD_LIKE_ENVIRONMENT_TOKENS:
        raise SystemExit(
            f"Refusing to profile against production-like environment '{value}'. "
            "Use a local, dev, test, QA, staging, sandbox, CI, perf, or non-prod environment."
        )

    if environment in ALLOWED_NON_PROD_ENVIRONMENTS or environment.startswith(ALLOWED_NON_PROD_PREFIXES):
        return environment

    allowed = ", ".join(sorted(ALLOWED_NON_PROD_ENVIRONMENTS))
    raise SystemExit(
        f"Refusing to profile without an explicit known non-production environment; got '{value}'. "
        f"Allowed values or prefixes: {allowed}."
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Profile a single backtest worker execution against a specific run id."
    )
    parser.add_argument("--run-id", required=True, help="Backtest run id to execute.")
    parser.add_argument(
        "--dsn",
        default=os.environ.get("POSTGRES_DSN", ""),
        help="Postgres DSN. Defaults to POSTGRES_DSN.",
    )
    parser.add_argument(
        "--environment",
        required=True,
        help="Explicit non-production profiling environment, for example local, dev, test, qa, staging, sandbox, ci, or perf.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=30,
        help="How many profiler rows to print.",
    )
    parser.add_argument(
        "--sort",
        default="cumtime",
        choices=("calls", "cumtime", "filename", "time"),
        help="pstats sort order.",
    )
    parser.add_argument(
        "--output",
        default="",
        help="Optional path for the raw .prof output.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    environment = validate_non_production_environment(args.environment)
    dsn = str(args.dsn or "").strip()
    if not dsn:
        raise SystemExit("--dsn or POSTGRES_DSN is required.")

    from core.backtest_runtime import execute_backtest_run

    profiler = cProfile.Profile()
    result = profiler.runcall(execute_backtest_run, dsn, run_id=args.run_id, execution_name="profile-backtest-runtime")

    stream = io.StringIO()
    stats = pstats.Stats(profiler, stream=stream).sort_stats(args.sort)
    stats.print_stats(max(1, int(args.limit)))
    print(stream.getvalue())
    print(
        f"summary final_equity={result.get('summary', {}).get('final_equity')} "
        f"trades={result.get('summary', {}).get('trades')}"
    )
    print(f"profile_environment={environment}")
    print(
        f"BACKTEST_RANKING_MAX_WORKERS={str(os.environ.get('BACKTEST_RANKING_MAX_WORKERS') or '1').strip() or '1'} "
        "(multiprocessing gate remains disabled until parity + benchmark thresholds are proven)"
    )

    output_path = str(args.output or "").strip()
    if output_path:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        profiler.dump_stats(str(path))
        print(f"wrote profiler output to {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
