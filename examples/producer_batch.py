import argparse
import logging
import os
import sys
import time

from faktory import Client


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("faktory_producer")


def run_batch_producer(
    faktory_url: str = "tcp://localhost:7419",
    task_name: str = "add",
    batch_size: int = 10,
    interval: int = 5,
) -> None:
    """Queues Faktory jobs in batches at regular intervals.

    This function maintains a persistent connection to the Faktory server and
    dispatches jobs using the high-performance PUSHB (batch) command.

    Args:
        faktory_url: The connection string for the Faktory server.
            Defaults to "tcp://localhost:7419".
        task_name: The worker task name to enqueue. Defaults to "add".
        batch_size: The number of jobs to include in each batch. Defaults to 10.
        interval: The number of seconds to sleep between batch dispatches.
            Defaults to 5.

    Raises:
        ConnectionError: If the producer cannot establish a link to Faktory.
    """

    logger.info("Initializing producer. Target: %s | Task: %s", faktory_url, task_name)

    try:
        with Client(faktory=faktory_url) as client:
            while True:
                jobs = [
                    client._build_job_payload(task_name, args=(i, i + 1))
                    for i in range(batch_size)
                ]

                logger.info("Pushing batch of %d jobs...", len(jobs))

                if client.push_bulk(jobs):
                    logger.info("✅ Batch successfully accepted by Faktory.")
                else:
                    logger.error("❌ Batch rejected by Faktory server.")

                time.sleep(interval)

    except (ConnectionRefusedError, OSError) as e:
        logger.error("Failed to connect to Faktory at %s: %s", faktory_url, e)
        raise


def parse_arguments() -> argparse.Namespace:
    """Parses command-line arguments and displays professional help descriptions."""

    parser = argparse.ArgumentParser(
        prog="faktory-batch-producer",
        description="🚀 High-performance utility to dispatch Faktory jobs using PUSHB.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog="Usage example: python producer_batch.py --task 'my_job' --size 50 --interval 2",
    )

    parser.add_argument(
        "--url",
        type=str,
        default=os.getenv("FAKTORY_URL", "tcp://localhost:7419"),
        help="The connection string for the Faktory server.",
    )

    parser.add_argument(
        "--task",
        type=str,
        default="add",
        help="The name of the worker task (jobtype) to be executed by the workers.",
    )

    parser.add_argument(
        "--size",
        type=int,
        default=10,
        help="The number of jobs to package into a single PUSHB batch.",
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=5,
        help="The waiting time (in seconds) between each batch submission.",
    )

    return parser.parse_args()


def main() -> None:
    """Entry point for the Faktory Batch Producer CLI."""
    args = parse_arguments()

    try:
        run_batch_producer(
            faktory_url=args.url,
            task_name=args.task,
            batch_size=args.size,
            interval=args.interval,
        )
    except KeyboardInterrupt:
        logger.info("Shutdown signal received. Exiting gracefully...")
    except Exception:
        logger.exception("A fatal error occurred during production")
        sys.exit(1)


if __name__ == "__main__":
    main()
