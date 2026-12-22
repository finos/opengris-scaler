# sentinel for a quantity or count with no upper limit
NO_LIMIT = -1

# how long a parent waits for a scheduler or object storage process it started to listen
READINESS_TIMEOUT_SECONDS = 30

# how long a client that leaves waits for its tasks to be canceled; after that, the scheduler cancels them on its own
CLIENT_DISCONNECT_CANCEL_TIMEOUT_SECONDS = 10

# seconds a combo process may take to exit past its drain deadline before it is terminated
CLUSTER_SHUTDOWN_TIMEOUT_SECONDS = 10

# a Resource's cpu is a UInt16 in tenths of a percent of one core
RESOURCE_CPU_UNITS_PER_PERCENT = 10
RESOURCE_CPU_MAX = 2**16 - 1

# the monitor binds next to the scheduler unless configured otherwise
DEFAULT_MONITOR_PORT_OFFSET = 2

# vanilla scaling adds a worker above VANILLA_UPPER_TASK_RATIO tasks per worker, shrinks below VANILLA_LOWER_TASK_RATIO
VANILLA_LOWER_TASK_RATIO = 1
VANILLA_UPPER_TASK_RATIO = 10

# a client or worker sends its next heartbeat after the last one's echo, or after this long: a cut can lose the echo
HEARTBEAT_ECHO_TIMEOUT_SECONDS = 5

# how often a worker manager's unit controller reconciles; it reads only state that messages wrote
WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS = 1

# seconds a worker manager waits before it creates a unit after losing one; doubles on each consecutive loss
WORKER_MANAGER_RESTART_BACKOFF_SECONDS = 1

# a unit that stays active this long proves the unit recipe works, so the crash-loop backoff starts over
WORKER_MANAGER_UNIT_STABLE_SECONDS = 60

# the crash-loop backoff doubles on each consecutive loss, up to this many times
WORKER_MANAGER_MAX_RESTART_BACKOFF_DOUBLINGS = 5

# AWS Batch rejects every job submitted with a shorter timeout
AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS = 60

# an EKS worker manager reads its Deployments again on a command once the last read is this old, to see new ones
WORKER_MANAGER_EKS_READ_MAX_AGE_SECONDS = 60

# an EKS worker manager reads and writes its Deployments at most this often, and this long after a failed call
WORKER_MANAGER_EKS_SYNC_INTERVAL_SECONDS = 2
WORKER_MANAGER_EKS_RETRY_SECONDS = 10

# how long one call to the Kubernetes API, and one run of the AWS credentials command, may take
WORKER_MANAGER_EKS_HTTP_TIMEOUT_SECONDS = 30
WORKER_MANAGER_EKS_CREDENTIALS_COMMAND_TIMEOUT_SECONDS = 60

# the credentials command runs again once its credentials expire within this long
WORKER_MANAGER_EKS_CREDENTIALS_REFRESH_MARGIN_SECONDS = 300

# Kubernetes deletes a finished Job, and its pod, this long after it ends
WORKER_MANAGER_EKS_JOB_TTL_SECONDS = 600

# a lost unit's pod gets this grace period, not its terminationGracePeriodSeconds: a hung unit drains nothing
WORKER_MANAGER_EKS_LOST_POD_GRACE_SECONDS = 30

# a unit that sent no heartbeat for this long has likely lost its pod: its replacement serves first
WORKER_MANAGER_EKS_SILENT_UNIT_SECONDS = 30

# OpenTelemetry SDK environment variables Scaler reads; the SDK reads every other OTEL_ variable itself
OTEL_ENVIRONMENT_PREFIX = "OTEL_"
OTLP_ENDPOINT_ENV = "OTEL_EXPORTER_OTLP_ENDPOINT"
OTLP_HEADERS_ENV = "OTEL_EXPORTER_OTLP_HEADERS"
OTLP_EXPORTER_ENV_PREFIX = "OTEL_EXPORTER_OTLP_"
SDK_DISABLED_ENV = "OTEL_SDK_DISABLED"

# W3C trace context headers, and the environment variables that carry them into a process started inside a trace
TRACEPARENT_HEADER = "traceparent"
TRACESTATE_HEADER = "tracestate"
BAGGAGE_HEADER = "baggage"
TRACEPARENT_ENV = "TRACEPARENT"
TRACESTATE_ENV = "TRACESTATE"
BAGGAGE_ENV = "BAGGAGE"

# Resource.cpu is in tenths of a percent of one core: 992 is 99.2%
RESOURCE_CPU_UNITS_PER_CORE = 1000

# how often the scheduler's lag monitor wakes; its oversleep is the time other callbacks held the event loop
EVENT_LOOP_LAG_SAMPLE_SECONDS = 1

# the SDK's default histogram buckets (0, 5, 10, ... 10000) suit milliseconds; the lag histogram records seconds
EVENT_LOOP_LAG_BUCKET_BOUNDARIES_SECONDS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)

# OTLP export requests a relaying process holds while its connector is slow; the SDK batches up to 512 spans per request
OTEL_RELAY_BUFFER_CAPACITY = 1024

# how often a relaying worker sends its buffered batches; the SDK's own export delays are 5s for spans and logs
OTEL_RELAY_SEND_INTERVAL_SECONDS = 1

# relayed export requests the scheduler holds for the collector, and how long it waits on one POST
OTEL_FORWARD_QUEUE_CAPACITY = 1024
OTEL_FORWARD_TIMEOUT_SECONDS = 10
# queued batches of one signal go out as one POST up to this size, well under the collector's 20 MiB default limit
OTEL_FORWARD_MERGE_BYTES = 4 * 1024 * 1024
