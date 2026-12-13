import csv
import json
import logging
import re
import subprocess
import sys

from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
VALIDATOR = PROJECT_ROOT / "quality" / "validate_pipeline.py"
REPORT_DIR = PROJECT_ROOT / "data" / "quality_reports"

REPORT_DIR.mkdir(parents=True, exist_ok=True)

timestamp = datetime.now(timezone.utc)
timestamp_label = timestamp.strftime("%Y%m%d_%H%M%S")

LOG_FILE = REPORT_DIR / "quality_monitor.log"
JSON_REPORT = REPORT_DIR / f"quality_report_{timestamp_label}.json"
HISTORY_FILE = REPORT_DIR / "quality_history.csv"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger("MarketPulseQualityMonitor")


def run_validation():
    logger.info("Starting MarketPulse data quality monitoring.")

    result = subprocess.run(
        [sys.executable, str(VALIDATOR)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
    )

    output = result.stdout + result.stderr

    if output.strip():
        print(output)

    total_match = re.search(r"Total checks:\s*(\d+)", output)
    passed_match = re.search(r"Passed checks:\s*(\d+)", output)
    failed_match = re.search(r"Failed checks:\s*(\d+)", output)

    total = int(total_match.group(1)) if total_match else 0
    passed = int(passed_match.group(1)) if passed_match else 0
    failed = int(failed_match.group(1)) if failed_match else 0

    status = (
        "PASSED" if result.returncode == 0 and total > 0 and failed == 0 else "FAILED"
    )

    report = {
        "pipeline": "MarketPulse",
        "timestamp_utc": timestamp.isoformat(),
        "status": status,
        "total_checks": total,
        "passed_checks": passed,
        "failed_checks": failed,
        "exit_code": result.returncode,
        "validation_output": output,
    }

    with JSON_REPORT.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    history_exists = HISTORY_FILE.exists()

    with HISTORY_FILE.open("a", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "timestamp_utc",
                "status",
                "total_checks",
                "passed_checks",
                "failed_checks",
            ],
        )

        if not history_exists:
            writer.writeheader()

        writer.writerow(
            {
                "timestamp_utc": timestamp.isoformat(),
                "status": status,
                "total_checks": total,
                "passed_checks": passed,
                "failed_checks": failed,
            }
        )

    logger.info("Validation status: %s", status)
    logger.info("Checks passed: %s/%s", passed, total)
    logger.info("JSON report: %s", JSON_REPORT)
    logger.info("History file: %s", HISTORY_FILE)

    if status == "FAILED":
        logger.error("Data quality monitoring detected a failure.")
        return 1

    logger.info("All data quality checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(run_validation())
