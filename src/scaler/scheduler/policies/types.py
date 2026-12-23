import enum


class PolicyEngineType(enum.Enum):
    SIMPLE = "simple"
    WATERFALL_V1 = "waterfall_v1"

    def __str__(self) -> str:
        return self.name


class AllocationPolicyStrategy(enum.Enum):
    CAPABILITY = "capability"
    EVEN_LOAD = "even_load"

    def __str__(self) -> str:
        return self.name


class ScalingPolicyStrategy(enum.Enum):
    STATIC = "static"
    VANILLA = "vanilla"
    CAPABILITY = "capability"

    def __str__(self) -> str:
        return self.name
