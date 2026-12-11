"""
This example uses the Prophet library with Scaler to perform parallelized cross-validation.
This reveals a ~4x speedup over the non-parallelized version.
"""

from multiprocessing import cpu_count
from timeit import default_timer as timer
from typing import Any, Callable, Iterable, List

import pandas as pd
import prophet.diagnostics
from prophet import Prophet

from scaler import Client, SchedulerClusterCombo


def main() -> None:
    cluster = SchedulerClusterCombo(n_workers=cpu_count())

    with Client(scheduler_address=cluster.scheduler_address) as client:
        # Load the data
        df = pd.read_csv(
            "https://raw.githubusercontent.com/facebook/prophet/master/examples/example_wp_log_peyton_manning.csv",
            parse_dates=["ds"],
        )

        model = Prophet(daily_seasonality=False)

        # Scaler is not involved in the fitting process
        model.fit(df)

        # This adapts the Scaler client to the Prophet diagnostics API
        class Adapter:
            def __init__(self, client: Client) -> None:
                self.client = client

            def map(self, func: Callable[..., Any], *iterables: Iterable[Any]) -> List[Any]:
                return self.client.starmap(func, list(zip(*iterables)))

        # non-parallelized cross-validation
        start = timer()
        prophet.diagnostics.cross_validation(
            model, initial="730 days", period="180 days", horizon="365 days", parallel=None
        )
        non_parallel_time = timer() - start

        # Parallelized cross-validation via Scaler
        start = timer()
        prophet.diagnostics.cross_validation(
            model, initial="730 days", period="180 days", horizon="365 days", parallel=Adapter(client)
        )
        parallel_time = timer() - start

    cluster.shutdown()

    print("-" * 30)
    print(f"Non-parallel time: {non_parallel_time:.2f}s")
    print(f"Parallel time: {parallel_time:.2f}s")
    print(f"Speedup: {non_parallel_time / parallel_time:.1f}x")


if __name__ == "__main__":
    main()
