from scaler.protocol.capnp import UnitCounts

STORAGE_SIZE_MODULUS = 1024.0
TIME_MODULUS = 1000


def format_bytes(number: float) -> str:
    for unit in ["B", "K", "M", "G"]:
        if number < STORAGE_SIZE_MODULUS:
            return f"{int(number)}{unit}" if unit in {"B", "K"} else f"{number:.1f}{unit}"

        number /= STORAGE_SIZE_MODULUS

    return f"{number:.1f}T"


def format_integer(number: int) -> str:
    return f"{number:,}"


def format_percentage(number: int) -> str:
    return f"{(number / 1000):.1%}"


def format_microseconds(number: int) -> str:
    if number < TIME_MODULUS:
        return f"{number / TIME_MODULUS:.1f}ms"

    milliseconds = number // TIME_MODULUS
    if milliseconds < TIME_MODULUS:
        return f"{milliseconds}ms"

    return f"{milliseconds // TIME_MODULUS}s"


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
    counts = {
        "creating": units.creating,
        "pending": units.pending,
        "active": units.active,
        "draining": units.draining,
        "abandoned": units.abandoned,
        "stopping": units.stopping,
    }
    return ", ".join(f"{count} {state}" for state, count in counts.items() if count) or "none"
