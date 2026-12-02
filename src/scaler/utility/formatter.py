from scaler.protocol.capnp import UnitCounts

STORAGE_SIZE_MODULUS = 1024.0
TIME_MODULUS = 1000


def format_bytes(number) -> str:
    for unit in ["B", "K", "M", "G", "T"]:
        if number >= STORAGE_SIZE_MODULUS:
            number /= STORAGE_SIZE_MODULUS
            continue

        if unit in {"B", "K"}:
            return f"{int(number)}{unit}"

        return f"{number:.1f}{unit}"

    raise ValueError("This should not happen")


def format_integer(number):
    return f"{number:,}"


def format_percentage(number: int):
    return f"{(number / 1000):.1%}"


def format_microseconds(number: int):
    for unit in ["us", "ms", "s"]:
        if number >= TIME_MODULUS:
            number = int(number / TIME_MODULUS)
            continue

        if unit == "us":
            return f"{number / TIME_MODULUS:.1f}ms"

        too_big_sign = "+" if unit == "s" and number > TIME_MODULUS else ""
        return f"{int(number)}{too_big_sign}{unit}"


def format_seconds(number: int) -> str:
    if number < 60:
        return f"{number}s"

    minutes, seconds = divmod(number, 60)
    if minutes < 60:
        return f"{minutes}m{seconds}s" if seconds else f"{minutes}m"

    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes}m" if minutes else f"{hours}h"


def format_unit_counts(units: UnitCounts) -> str:
    """The non-zero states, such as "1 active, 3 draining", or "none"."""
    counts = {"pending": units.pending, "active": units.active, "draining": units.draining, "stopping": units.stopping}
    return ", ".join(f"{count} {state}" for state, count in counts.items() if count) or "none"
