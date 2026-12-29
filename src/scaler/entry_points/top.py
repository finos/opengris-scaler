# PYTHON_ARGCOMPLETE_OK
import curses
import functools
from datetime import timedelta
from typing import Any, Dict, List, Literal, Tuple, TypedDict

from scaler.config.section import TOP_SECTION
from scaler.config.section.top import TopConfig
from scaler.io.network_backends import get_network_backend_from_env
from scaler.io.utility import generate_identity_from_name
from scaler.protocol.capnp import BaseMessage, StateScheduler, TaskState, UnitCounts
from scaler.utility.formatter import (
    format_bytes,
    format_integer,
    format_microseconds,
    format_percentage,
    format_seconds,
    format_unit_counts,
)

SORT_BY_OPTIONS = {
    ord("g"): "manager",
    ord("n"): "worker",
    ord("C"): "agt_cpu",
    ord("M"): "agt_rss",
    ord("c"): "cpu",
    ord("m"): "rss",
    ord("F"): "os_rss_free",
    ord("f"): "free",
    ord("w"): "sent",
    ord("d"): "queued",
    ord("s"): "suspended",
    ord("l"): "lag",
}


class SortState(TypedDict):
    sort_by: str
    sort_by_previous: str
    sort_reverse: bool


SORT_BY_STATE: SortState = {"sort_by": "cpu", "sort_by_previous": "cpu", "sort_reverse": True}


def main() -> None:
    curses.wrapper(poke, TopConfig.parse("A Top-like Application for Scaler Monitoring", TOP_SECTION))


def poke(screen: curses.window, config: TopConfig) -> None:
    screen.nodelay(True)

    identity = generate_identity_from_name("top")
    backend = get_network_backend_from_env()

    try:
        subscriber = backend.create_sync_subscriber(
            identity=identity,
            address=config.monitor_address,
            callback=functools.partial(show_status, screen=screen),
            timeout=timedelta(seconds=config.timeout_seconds),
            security_config=config.security,
        )
        subscriber.run()
    except KeyboardInterrupt:
        pass
    finally:
        backend.destroy()


def show_status(status: BaseMessage, screen: curses.window) -> None:
    if not isinstance(status, StateScheduler):
        return

    __change_option_state(screen.getch())

    scheduler_table = __generate_keyword_data(
        "scheduler",
        {
            "cpu": format_percentage(status.scheduler.cpu),
            "rss": format_bytes(status.scheduler.rss),
            "rss_free": format_bytes(status.rssFree),
        },
    )

    task_manager_table = __generate_keyword_data(
        "task_manager",
        dict(sorted((TaskState(pair.state).name, pair.count) for pair in status.taskManager.stateToCount)),
        format_integer_flag=True,
    )
    object_manager = __generate_keyword_data(
        "object_manager",
        {
            "num_of_objs": status.objectManager.numberOfObjects,
            "storage_objs": status.objectManager.storage.objectCount,
            "storage_size": format_bytes(status.objectManager.storage.totalBytes),
            "storage_wait": status.objectManager.storage.pendingRequests,
        },
    )
    sent_table = __generate_keyword_data(
        "scheduler_sent", {pair.client: pair.number for pair in status.binder.sent}, format_integer_flag=True
    )
    received_table = __generate_keyword_data(
        "scheduler_received", {pair.client: pair.number for pair in status.binder.received}, format_integer_flag=True
    )
    client_table = __generate_keyword_data(
        "client_manager",
        {client.clientId.decode(): client.numTask for client in status.clientManager.clients},
        key_col_length=18,
    )

    manager_map = {}
    if status.scalingManager.managedWorkers:
        for managed_worker in status.scalingManager.managedWorkers:
            manager_id_str = managed_worker.workerManagerID.decode()
            for worker_id in managed_worker.workerIDs:
                manager_map[worker_id.decode()] = manager_id_str

    # Include 'manager' as the first column for each worker; empty if not found
    worker_manager_table = __generate_worker_manager_table(
        [
            {
                "manager": manager_map.get(worker.workerId.decode(), ""),
                "worker": worker.workerId.decode(),
                "agt_cpu": worker.agent.cpu,
                "agt_rss": worker.agent.rss,
                "cpu": sum(p.resource.cpu for p in worker.processorStatuses),
                "rss": sum(p.resource.rss for p in worker.processorStatuses),
                "os_rss_free": worker.rssFree,
                "free": worker.free,
                "sent": worker.sent,
                "queued": worker.queued,
                "suspended": worker.suspended,
                "lag": worker.lagMicroseconds,
                "last": worker.lastSeenSeconds,
                "ITL": worker.itl,
                "state": worker.state.name,
            }
            for worker in status.workerManager.workers
        ],
        manager_length=10,
        worker_length=20,
    )

    table1 = __merge_tables(scheduler_table, object_manager, padding="|")
    table1 = __merge_tables(table1, task_manager_table, padding="|")
    table1 = __merge_tables(table1, sent_table, padding="|")
    table1 = __merge_tables(table1, received_table, padding="|")

    table3 = __merge_tables(worker_manager_table, client_table, padding="|")

    screen.clear()
    try:
        new_row, max_cols = __print_table(screen, 0, table1, padding=1)
    except curses.error:
        __print_too_small(screen)
        return

    try:
        screen.addstr(new_row, 0, "-" * max_cols)
        screen.addstr(new_row + 1, 0, "Shortcuts: " + " ".join([f"{v}[{chr(k)}]" for k, v in SORT_BY_OPTIONS.items()]))
        details = status.scalingManager.workerManagerDetails
        units = UnitCounts(
            creating=sum(d.units.creating for d in details),
            pending=sum(d.units.pending for d in details),
            active=sum(d.units.active for d in details),
            draining=sum(d.units.draining for d in details),
            abandoned=sum(d.units.abandoned for d in details),
            stopping=sum(d.units.stopping for d in details),
        )
        screen.addstr(
            new_row + 3,
            0,
            f"Total {len(status.scalingManager.managedWorkers)} manager(s) "
            f"with {len(status.workerManager.workers)} worker(s), units: {format_unit_counts(units)}",
        )
        _ = __print_table(screen, new_row + 4, table3)
    except curses.error:
        pass

    screen.refresh()


def __generate_keyword_data(
    title: str, data: Dict[str, Any], key_col_length: int = 0, format_integer_flag: bool = False
) -> List[List[Any]]:
    table = [[title, ""]]

    def format_integer_func(value: Any) -> Any:
        if format_integer_flag:
            return format_integer(value)

        return value

    table.extend([[__truncate(k, key_col_length), format_integer_func(v)] for k, v in data.items()])
    return table


def __generate_worker_manager_table(
    wm_data: List[Dict[str, Any]], manager_length: int, worker_length: int
) -> List[List[str]]:
    if not wm_data:
        headers = [["No workers"]]
        return headers

    wm_data = sorted(wm_data, key=lambda item: item[SORT_BY_STATE["sort_by"]], reverse=SORT_BY_STATE["sort_reverse"])

    for row in wm_data:
        row["manager"] = __truncate(row["manager"], manager_length, how="left")
        row["worker"] = __truncate(row["worker"], worker_length, how="left")
        row["agt_cpu"] = format_percentage(row["agt_cpu"])
        row["agt_rss"] = format_bytes(row["agt_rss"])
        row["cpu"] = format_percentage(row["cpu"])
        row["rss"] = format_bytes(row["rss"])
        row["os_rss_free"] = format_bytes(row["os_rss_free"])

        last = row.pop("last")
        last = f"({format_seconds(last)}) " if last > 5 else ""
        row["lag"] = last + format_microseconds(row["lag"])

    worker_manager_table = [[f"[{v}]" if v == SORT_BY_STATE["sort_by"] else v for v in wm_data[0].keys()]]
    worker_manager_table.extend([list(worker.values()) for worker in wm_data])
    return worker_manager_table


def __print_table(screen: curses.window, line_number: int, data: List[List[Any]], padding: int = 1) -> Tuple[int, int]:
    col_widths = [max(len(str(row[i])) for row in data) for i in range(len(data[0]))]

    for i, header in enumerate(data[0]):
        screen.addstr(line_number, sum(col_widths[:i]) + (padding * i), str(header).rjust(col_widths[i]))

    for i, row in enumerate(data[1:], start=1):
        for j, cell in enumerate(row):
            screen.addstr(line_number + i, sum(col_widths[:j]) + (padding * j), str(cell).rjust(col_widths[j]))

    return line_number + len(data), sum(col_widths) + (padding * len(col_widths))


def __merge_tables(left: List[List[Any]], right: List[List[Any]], padding: str = "") -> List[List[Any]]:
    if not left:
        return right

    if not right:
        return left

    result = []
    for i in range(max(len(left), len(right))):
        if i < len(left):
            left_row = left[i]
        else:
            left_row = [""] * len(left[0])

        if i < len(right):
            right_row = right[i]
        else:
            right_row = [""] * len(right[0])

        if padding:
            padding_column = [padding]
            result.append(left_row + padding_column + right_row)
        else:
            result.append(left_row + right_row)

    return result


def __truncate(string: str, number: int, how: Literal["left", "right"] = "left") -> str:
    if number <= 0:
        return string

    if len(string) <= number:
        return string

    if how == "left":
        return f"{string[:number]}+"
    else:
        return f"+{string[-number:]}"


def __print_too_small(screen: curses.window) -> None:
    screen.clear()
    screen.addstr(0, 0, "Your terminal is too small to show")
    screen.refresh()


def __change_option_state(option: int) -> None:
    if option not in SORT_BY_OPTIONS.keys():
        return

    SORT_BY_STATE["sort_by_previous"] = SORT_BY_STATE["sort_by"]
    SORT_BY_STATE["sort_by"] = SORT_BY_OPTIONS[option]
    if SORT_BY_STATE["sort_by"] != SORT_BY_STATE["sort_by_previous"]:
        SORT_BY_STATE["sort_reverse"] = True
        return

    SORT_BY_STATE["sort_reverse"] = not SORT_BY_STATE["sort_reverse"]
