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

# how often a worker manager's unit controller reconciles; it reads only state that messages wrote
WORKER_MANAGER_UNIT_CONTROLLER_INTERVAL_SECONDS = 1

# a child worker manager that hears no echo from its parent for this long drains its fleet and exits
WORKER_MANAGER_PARENT_TIMEOUT_SECONDS = 60

# seconds a worker manager waits before it creates a unit after losing one; doubles on each consecutive loss
WORKER_MANAGER_RESTART_BACKOFF_SECONDS = 1

# a unit that stays active this long proves the unit recipe works, so the crash-loop backoff starts over
WORKER_MANAGER_UNIT_STABLE_SECONDS = 60

# the crash-loop backoff doubles on each consecutive loss, up to this many times
WORKER_MANAGER_MAX_RESTART_BACKOFF_DOUBLINGS = 5

# a worker manager whose event loop is blocked this long exits: one ORB release blocks it 58 s if EC2 is unreachable
WORKER_MANAGER_WATCHDOG_TIMEOUT_SECONDS = 600

# how often the event loop of a worker manager resets that countdown
WORKER_MANAGER_WATCHDOG_RESET_INTERVAL_SECONDS = 1

# AWS Batch rejects every job submitted with a shorter timeout
AWS_BATCH_MIN_JOB_TIMEOUT_SECONDS = 60
