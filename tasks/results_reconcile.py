from __future__ import annotations

import logging

from asset_allocation_runtime_common.results_repository import ResultsRepository

logger = logging.getLogger("asset-allocation.tasks.results")


def main() -> int:
    result = ResultsRepository().reconcile()
    logger.info(
        "results_reconcile dry_run=%s ranking_dirty=%s ranking_noop=%s canonical_enqueued=%s canonical_up_to_date=%s canonical_skipped=%s publication_signals_processed=%s publication_signals_error=%s error_count=%s",
        False,
        result.rankingDirtyCount,
        result.rankingNoopCount,
        result.canonicalEnqueuedCount,
        result.canonicalUpToDateCount,
        result.canonicalSkippedCount,
        result.publicationSignalsProcessedCount,
        result.publicationSignalsErrorCount,
        result.errorCount,
    )
    if result.errorCount > 0:
        logger.error("results_reconcile errors=%s", result.errors)
        return 1
    return 0


if __name__ == "__main__":
    from tasks.common.job_entrypoint import run_logged_job

    raise SystemExit(
        run_logged_job(
            job_name="results-reconcile-job",
            run=main,
            log_info=logger.info,
            log_warning=logger.warning,
            log_error=logger.error,
            log_exception=logger.exception,
        )
    )
