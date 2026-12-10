AWS Raw ECS Worker Manager
==========================

The AWS Raw ECS worker manager provisions Scaler workers as `AWS Fargate <https://aws.amazon.com/fargate/>`_ tasks inside an `ECS <https://aws.amazon.com/ecs/>`_ cluster. Unlike the :doc:`AWS HPC Batch worker manager <aws_hpc_batch>`, which runs each Scaler *task* as a separate cloud job, the AWS Raw ECS worker manager launches full Scaler *worker processes* in Fargate containers. This means workers connect back to the scheduler and process tasks the same way local workers do, with the scheduler handling load balancing and scaling.

Prerequisites
-------------

* An AWS account
* `AWS CLI <https://docs.aws.amazon.com/cli/latest/userguide/install-cliv2.html>`_ installed and configured (``aws configure``)
* Python packages: ``pip install opengris-scaler boto3``
* A VPC with at least one subnet that has internet access (a public subnet with an Internet Gateway, or a private subnet with a NAT Gateway)

Quick Start
-----------

.. warning::

   Do not use ``pip install awscli`` for this setup. That installs AWS CLI v1.
   Use the official AWS CLI v2 installer instead.

.. tabs::

   .. group-tab:: Linux x86_64

      .. code-block:: bash

         curl "https://awscli.amazonaws.com/awscli-exe-linux-x86_64.zip" -o "awscliv2.zip"
         unzip awscliv2.zip
         sudo ./aws/install

         aws --version

   .. group-tab:: Linux ARM64

      .. code-block:: bash

         curl "https://awscli.amazonaws.com/awscli-exe-linux-aarch64.zip" -o "awscliv2.zip"
         unzip awscliv2.zip
         sudo ./aws/install

Create a virtual environment and install Scaler with AWS extras:

.. code-block:: bash

   python -m venv .venv
   source .venv/bin/activate
   pip install opengris-scaler[aws]

Authenticate with AWS CLI:

.. tabs::

   .. group-tab:: Local Machine

      .. code-block:: bash

         aws login

      Click the page link and proceed in your default browser to sign in, then
      follow the AWS CLI instructions in the terminal.

   .. group-tab:: Remote Server

      .. code-block:: bash

         aws login --remote

      Open the URL printed by the command in your local browser, complete
      sign-in, then copy the returned code/token and paste it back into the
      remote terminal to finish login.

AWS Permissions
~~~~~~~~~~~~~~~

.. tabs::

   .. group-tab:: AWS Root account

      The AWS root account does not require additional IAM policy grants for this setup.

   .. group-tab:: IAM User

      If you use an IAM user, grant at least these permissions:

      * **ECS**: ``ecs:CreateCluster``, ``ecs:DescribeClusters``, ``ecs:RegisterTaskDefinition``,
        ``ecs:DescribeTaskDefinition``, ``ecs:RunTask``, ``ecs:StopTask``
      * **IAM**: ``iam:CreateRole``, ``iam:AttachRolePolicy``, ``iam:GetRole``, ``iam:PassRole``
      * **EC2**: ``ec2:DescribeSubnets``, ``ec2:DescribeSecurityGroups``

      Quick-start managed policies:

      .. code-block:: text

         AmazonECS_FullAccess
         IAMFullAccess

Start Services
~~~~~~~~~~~~~~

Before starting services, make sure the scheduler endpoint is reachable from
ECS tasks. If this machine is behind a firewall/private network, configure NAT
or equivalent routing. If this machine already has a public IP, you can skip
NAT setup.

Get one subnet ID from your default VPC:

.. code-block:: bash

   aws ec2 describe-subnets \
        --filters "Name=default-for-az,Values=true" \
        --query "Subnets[0].SubnetId" \
        --output text

Copy ``config.toml`` below, replace ``PUBLIC_IP`` and subnet values, then start
services:

.. tabs::

   .. group-tab:: config.toml

      .. code-block:: toml
         :caption: config.toml

         [object_storage_server]
         bind_address = "tcp://127.0.0.1:8517"

         [scheduler]
         bind_address = "tcp://0.0.0.0:8516"
         object_storage_address = "tcp://127.0.0.1:8517"

         [[worker_manager]]
         type = "aws_raw_ecs"
         scheduler_address = "tcp://127.0.0.1:8516"
         worker_scheduler_address = "tcp://<PUBLIC_IP>:8516"
         children_address = "tcp://0.0.0.0:8519"
         advertised_children_address = "tcp://<PUBLIC_IP>:8519"
         object_storage_address = "tcp://<PUBLIC_IP>:8517"
         worker_manager_id = "wm-ecs"
         ecs_subnets = "subnet-0abc1234def56789a"
         aws_region = "us-east-1"
         max_task_concurrency = 4
         ecs_task_cpu = 4
         ecs_task_memory = 30
         python_version = "3.12"
         requirements_txt = """
         opengris-scaler
         """

      Run command:

      .. code-block:: bash

         scaler config.toml

   .. group-tab:: command line

      .. code-block:: bash

         scaler_object_storage_server tcp://127.0.0.1:8517
         scaler_scheduler tcp://0.0.0.0:8516 --object-storage-address tcp://127.0.0.1:8517 --policy-content "allocate=even_load; scaling=vanilla"
         scaler_worker_manager aws_raw_ecs tcp://127.0.0.1:8516 \
             --worker-scheduler-address tcp://<PUBLIC_IP>:8516 \
             --children-address tcp://0.0.0.0:8519 \
             --advertised-children-address tcp://<PUBLIC_IP>:8519 \
             --object-storage-address tcp://<PUBLIC_IP>:8517 \
             --worker-manager-id wm-ecs \
             --ecs-subnets subnet-0abc1234def56789a \
             --aws-region us-east-1 \
             --max-task-concurrency 4 \
             --ecs-task-cpu 4 \
             --ecs-task-memory 30 \
             --python-version 3.12 \
             --requirements-txt "opengris-scaler"

After services are up, use a client to submit tasks to ECS-provisioned workers.

.. code-block:: python
   :caption: my_client.py (Terminal 3)

   from scaler import Client

   def compute(x):
       return x ** 2

   with Client(scheduler_address="tcp://<PUBLIC_IP>:8516") as client:
       futures = client.map(compute, range(50))
       print([f.result() for f in futures])

Detailed Setup
--------------

Step 1: Find Your Subnet IDs
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The ECS worker manager needs at least one subnet ID to launch Fargate tasks. Find your default VPC subnets:

.. code-block:: bash

   aws ec2 describe-subnets \
       --filters "Name=default-for-az,Values=true" \
       --query "Subnets[].SubnetId" \
       --output text

Copy one or more subnet IDs (e.g. ``subnet-0abc1234def56789a``).

Step 2: Start the Scheduler
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The scheduler must be reachable from the Fargate tasks. Use your machine's public or private IP (not ``127.0.0.1``):

.. code-block:: bash

   scaler_object_storage_server tcp://127.0.0.1:8517
   scaler_scheduler tcp://0.0.0.0:8516 \
       --object-storage-address tcp://127.0.0.1:8517 \
       --policy-content "allocate=even_load; scaling=vanilla"


.. important::
   Fargate tasks must be able to reach the scheduler address and ``children_address`` over the network. Ensure your security group allows inbound TCP on port 8516 and on the ``children_address`` port from the Fargate subnet CIDR, and that ``worker_scheduler_address`` and ``advertised_children_address`` are addresses the tasks can reach.

Step 3: Start the AWS Raw ECS Worker Manager
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. tabs::

   .. group-tab:: config.toml

      .. code-block:: toml
         :caption: config.toml

         [[worker_manager]]
         type = "aws_raw_ecs"
         scheduler_address = "tcp://127.0.0.1:8516"
         worker_scheduler_address = "tcp://<PUBLIC_IP>:8516"
         children_address = "tcp://0.0.0.0:8519"
         advertised_children_address = "tcp://<PUBLIC_IP>:8519"
         object_storage_address = "tcp://<PUBLIC_IP>:8517"
         worker_manager_id = "wm-ecs"
         ecs_subnets = "subnet-0abc1234def56789a"
         aws_region = "us-east-1"
         max_task_concurrency = 4
         ecs_task_cpu = 4
         ecs_task_memory = 30
         python_version = "3.12"
         requirements_txt = """
         opengris-scaler
         """
         ecs_cluster = "scaler-cluster"
         ecs_task_definition = "scaler-task-definition"
         ecs_task_image = "public.ecr.aws/v4u8j8r6/scaler:latest"

      Run command:

      .. code-block:: bash

         scaler config.toml

   .. group-tab:: command line

      .. code-block:: bash

         scaler_worker_manager aws_raw_ecs tcp://127.0.0.1:8516 \
             --worker-scheduler-address tcp://<PUBLIC_IP>:8516 \
             --children-address tcp://0.0.0.0:8519 \
             --advertised-children-address tcp://<PUBLIC_IP>:8519 \
             --object-storage-address tcp://<PUBLIC_IP>:8517 \
             --worker-manager-id wm-ecs \
             --ecs-subnets subnet-0abc1234def56789a \
             --aws-region us-east-1 \
             --max-task-concurrency 4 \
             --ecs-task-cpu 4 \
             --ecs-task-memory 30 \
             --python-version 3.12 \
             --requirements-txt "opengris-scaler"

Step 4: Submit Tasks
~~~~~~~~~~~~~~~~~~~~

.. code-block:: python

   from scaler import Client

   def compute(x):
       return x ** 2

   with Client(scheduler_address="tcp://<PUBLIC_IP>:8516") as client:
       futures = client.map(compute, range(50))
       results = [f.result() for f in futures]
       print(results)

How It Works
------------

1. The AWS Raw ECS worker manager connects to the Scaler scheduler and sends periodic heartbeats.
2. On each heartbeat, the scheduler responds with a ``setDesiredTaskConcurrency`` command declaring the target worker count per capability set.
3. The worker manager converges by calling ``ecs:RunTask`` to launch Fargate tasks running the Scaler worker container when the target exceeds the current count, or by stopping Fargate tasks when the target is below it.
4. Each Fargate task runs ``scaler_cluster`` inside the container, spawning one or more worker processes (controlled by ``--ecs-task-cpu``).
5. Workers connect back to the scheduler and process tasks like local workers.

Configuration Reference
------------------------

AWS Raw ECS Parameters
~~~~~~~~~~~~~~~~~~~~~~~

* ``scheduler_address`` (positional, required): Address of the Scaler scheduler. Must be reachable from Fargate tasks.
* ``--ecs-subnets`` (required): Comma-separated list of VPC subnet IDs for Fargate tasks.
* ``--aws-region``: AWS region (default: ``us-east-1``).
* ``--aws-access-key-id``: AWS access key (default: uses environment/profile).
* ``--aws-secret-access-key``: AWS secret key (default: uses environment/profile).
* ``--ecs-cluster``: ECS cluster name (default: ``scaler-cluster``). Created automatically if missing.
* ``--ecs-task-definition``: Task definition family name (default: ``scaler-task-definition``). Created automatically if missing.
* ``--ecs-task-image``: Container image (default: ``public.ecr.aws/v4u8j8r6/scaler:latest``).
* ``--ecs-task-cpu``: Number of vCPUs per Fargate task (default: ``4``). Also determines the number of worker processes per task.
* ``--ecs-task-memory``: Memory per Fargate task in GB (default: ``30``).
* ``--python-version`` (``python_version``, required): Python version for the container (e.g. ``3.12``).
* ``--requirements-txt`` (``requirements_txt``, required): Packages to install in the container at startup. Must include ``opengris-scaler``. Can be an inline newline-separated string or a path to a file.
* ``--max-task-concurrency`` (``-mtc``): Maximum total number of workers across all Fargate tasks (default: local CPU count). The number of tasks launched is ``ceil(max_task_concurrency / ecs_task_cpu)``, so the actual worker count may exceed ``max_task_concurrency`` by up to ``ecs_task_cpu - 1`` due to rounding.

Common Parameters
~~~~~~~~~~~~~~~~~

For worker behavior, logging, and event loop options, see :doc:`common_parameters`.

Architecture
------------

.. code-block:: text

   ┌─────────┐     ┌───────────┐     ┌──────────────────┐     ┌─────────────────────┐
   │  Client │────>│ Scheduler │<───>│ ECS WorkerManager│────>│ AWS ECS (Fargate)   │
   └─────────┘     └─────┬─────┘     └──────────────────┘     └──────────┬──────────┘
                         │                                               │
                         │            ┌──────────────────┐               │
                         └───────────>│  Object Storage  │<──────────────┘
                                      └──────────────────┘       (scaler_cluster
                                                                  runs inside each
                                                                  Fargate task)

1. The scheduler sends a ``setDesiredTaskConcurrency`` command to the ECS worker manager on each heartbeat, declaring the desired worker count per capability set.
2. The worker manager calls ``ecs:RunTask`` to launch Fargate tasks running ``scaler_cluster``.
3. Workers inside each Fargate task connect back to the scheduler and process tasks like local workers.
4. The worker manager auto-creates the ECS cluster and task definition on first run if they don't exist.

Troubleshooting
---------------

**Tasks stuck in PROVISIONING:**
Check that your subnets have a route to the internet (either a public subnet with an Internet Gateway, or a private subnet with a NAT Gateway). Fargate needs internet access to pull container images.

**Workers can't connect to scheduler:**
Ensure the scheduler address is a public/private IP reachable from the Fargate subnet. Update security group inbound rules to allow TCP traffic on port 8516.

**Permission errors on RunTask:**
Ensure the ``ecsTaskExecutionRole`` IAM role exists and has the ``AmazonECSTaskExecutionRolePolicy`` attached. The worker manager creates this automatically on first run.
