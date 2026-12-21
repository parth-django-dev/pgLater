"""Example handlers for the local worker walkthrough."""

import time

from pglater import scheduler


@scheduler.job("report")
def report(number: int, delay: float = 0) -> None:
    print(f"Starting report {number}", flush=True)
    time.sleep(delay)
    print(f"Finished report {number}", flush=True)
