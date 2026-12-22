AWS EKS Worker Manager
======================

The EKS worker manager runs units as the pods of Kubernetes Deployments in an `Amazon EKS <https://aws.amazon.com/eks/>`_ cluster.
Each pod runs a :doc:`native` worker manager, which dials this one and starts the workers.
The Deployments hold the image, the resources and the start command: the worker manager only chooses how many pods each one runs.
Its options are in :ref:`the commands reference <cmd-aws-eks>`.

How It Works
------------

* The worker manager reads the Deployments of ``namespace`` whose annotation ``KEY`` has the value ``VALUE``, from ``deployment_annotation = "KEY=VALUE"``.
* Each Deployment's annotations give the capabilities of its workers and the number of workers in each pod.
* The scheduler asks for workers by capabilities, and each request goes to one Deployment that serves it: the one with the fewest capabilities, then the first by name.
  So tasks without capabilities go to the Deployment with the fewest capabilities, such as one with none.
  A Deployment serves a request when it offers every capability that the request asks for.
  The demand above the ``scaler/max-units`` of a Deployment goes to the next one by name with the same capabilities.
* One unit is one pod:

  * ``unit_kind = "replica"`` (the default): the worker manager sets the replica count of the Deployment.
  * ``unit_kind = "job"``: the worker manager creates a Job from the pod template of the Deployment for each unit, and the Deployment stays at 0 replicas.

* A pod that dials the worker manager gets the task concurrency to run, waits, or is told to drain and exit.
* A scale-down waits for ``scale_down_cooldown_seconds``, then tells the pods it sheds to drain.
  In replica mode, a drained pod removes its ready file, and its container restarts and waits.
  The worker manager then lowers the replica count, and Kubernetes deletes the pods that are not ready first.
  In job mode, a drained pod exits, and its Job completes.
  A Job counts until a read shows it complete, up to 60 seconds later.
* The worker manager reads the Deployments again when the scheduler sends a command and the last read is older than 60 seconds, and before it changes a Deployment.
  A failed read keeps the last one, and is tried again 10 seconds later.
* A pod drains its workers as soon as its worker manager exits, or once it has heard nothing from it for its own ``--unit-timeout-seconds``.
  In job mode the pod then exits, and frees its node.
  In replica mode its container restarts and waits: the replica count stays until a worker manager runs again.
  The next worker manager keeps the pods that dial it, and sheds those that the demand does not need after ``scale_down_cooldown_seconds``.
* A pod that sends no heartbeat for ``unit_timeout_seconds`` is deleted, and its Deployment, or its Job, starts another.
  It gets 30 seconds to stop, not its ``terminationGracePeriodSeconds``: a pod that hangs cannot drain.
* When the scheduler shuts down or exits, every pod drains and exits, every Deployment that the worker manager scales goes to 0 replicas, and the worker manager exits.
  A scheduler that answers no heartbeat for ``unit_timeout_seconds``, such as one that hangs, ends the fleet the same way.
* A Deployment that loses the annotation, or that the worker manager refuses, keeps its replicas: the worker manager no longer scales it.

The Deployments
---------------

Each Deployment that runs units needs:

* The annotation of ``deployment_annotation``, such as ``scaler/worker-manager: prod``.
* ``scaler/workers-per-unit``: the number of workers in each pod, at least 1.
* ``scaler/capabilities`` (optional): the capabilities of the workers, in the format of ``--per-worker-capabilities``.
  Of two Deployments with the same capabilities, the second by name stays at 0 pods until the first is at its ``scaler/max-units``.
* ``scaler/max-units`` (optional): the most pods of the Deployment that serve at once, at least 0, such as a cap on the pods of an expensive image.
  The demand above it waits, unless another Deployment has the same capabilities.
  Pods that drain their tasks after a scale-down, and the extra pods of a rolling update, may run beyond it.
* ``scaler/scale-down-hysteresis-units`` (optional): a pod is shed only when the pods left can run the demand with this fraction of a pod to spare, from ``0`` (the default) to below ``1``.
* A name of at most 46 characters: Kubernetes adds 17 characters to name a pod, and a pod name has at most 63.
* In replica mode, a readiness probe that checks the ready file.
  Nothing else may set the replica count: no HorizontalPodAutoscaler, and a GitOps tool must ignore ``spec.replicas``.
* In job mode, 0 replicas.

The worker manager logs every Deployment it refuses, with the reason, and fails to start when it can run none.
The annotation names are options: ``capabilities_annotation``, ``workers_per_unit_annotation``, ``max_units_annotation`` and ``scale_down_hysteresis_annotation``.

The container of the pod:

* Runs ``scaler_worker_manager native`` as its first process, from ``command`` as a list or with ``exec`` in a shell.
  It then gets the SIGTERM that Kubernetes sends, and drains.
  A SIGTERM that comes while a shell still runs other commands before the ``exec`` is lost, and the pod stays for its whole grace period.
  ``shareProcessNamespace: true`` in the pod spec stops such a pod at once instead.
* Passes ``--unit-id $(POD_NAME)``, with ``POD_NAME`` from the downward API: the worker manager finds the Deployment of a pod by its name.
* Passes ``--parent-address``, the address of this worker manager's ``children_address`` as the pods reach it.
  Scaler takes IP addresses only, not host names: Kubernetes gives each pod the ClusterIP of every Service in its namespace in ``<SERVICE>_SERVICE_HOST``, for the Services created before the pod.
* Passes ``--ready-file``, the file the readiness probe checks.
* Passes the ``--worker-manager-id`` of the EKS worker manager, ``--per-worker-capabilities`` equal to ``scaler/capabilities``, and ``--max-task-concurrency`` equal to ``scaler/workers-per-unit``.
  Take each pair from one Helm value: the worker manager does not compare them.
* Sets ``terminationGracePeriodSeconds`` above the longest task, so that a busy pod that Kubernetes deletes finishes its tasks: in a rollout, a node drain, or a scale-down during a rollout, which Kubernetes shares between the old and the new pods.
* Passes ``--drain-timeout-seconds`` a few minutes below ``terminationGracePeriodSeconds``, so that a drain waits at most that long for a task that hangs, then the pod stops its workers itself.
  Its default, ``-1``, waits for the running tasks however long they take.

.. code-block:: yaml
   :caption: deployment.yaml

   apiVersion: apps/v1
   kind: Deployment
   metadata:
     name: cpu
     namespace: scaler
     annotations:
       scaler/worker-manager: prod
       scaler/capabilities: linux,cpu
       scaler/workers-per-unit: "4"
   spec:
     replicas: 0
     selector:
       matchLabels:
         app: scaler-cpu
     template:
       metadata:
         labels:
           app: scaler-cpu
       spec:
         terminationGracePeriodSeconds: 86400
         containers:
           - name: unit
             image: <an image with opengris-scaler installed>
             command:
               - scaler_worker_manager
               - native
               - tcp://<SCHEDULER_IP>:8516
               - --object-storage-address=tcp://<OBJECT_STORAGE_IP>:8517
               - --worker-manager-id=prod
               - --parent-address=tcp://$(SCALER_WORKER_MANAGER_SERVICE_HOST):8519
               - --unit-id=$(POD_NAME)
               - --per-worker-capabilities=linux,cpu
               - --max-task-concurrency=4
               - --ready-file=/tmp/scaler-ready
               - --drain-timeout-seconds=86100
             env:
               - name: POD_NAME
                 valueFrom:
                   fieldRef:
                     fieldPath: metadata.name
             readinessProbe:
               exec:
                 command: ["test", "-f", "/tmp/scaler-ready"]
               periodSeconds: 5
             resources:
               requests:
                 cpu: "4"

The worker options, ``--advertised-scheduler-address``, ``--object-storage-address``, ``--drain-timeout-seconds`` and ``--otel-advertised-endpoint`` belong to this start command.
The EKS worker manager refuses them, except ``--heartbeat-interval-seconds``, ``--io-threads`` and ``--event-loop``, which it uses itself.

The Worker Manager
------------------

.. tabs::

   .. group-tab:: config.toml

      .. code-block:: toml

         [[worker_manager]]
         type = "aws_eks"
         scheduler_address = "tcp://<SCHEDULER_IP>:8516"
         worker_manager_id = "prod"
         children_address = "tcp://0.0.0.0:8519"
         eks_cluster = "my-cluster"
         aws_region = "us-east-1"
         namespace = "scaler"
         deployment_annotation = "scaler/worker-manager=prod"
         max_task_concurrency = 64

      Run command:

      .. code-block:: bash

         scaler config.toml

   .. group-tab:: command line

      .. code-block:: bash

         scaler_worker_manager aws_eks tcp://<SCHEDULER_IP>:8516 \
             --worker-manager-id prod \
             --children-address tcp://0.0.0.0:8519 \
             --eks-cluster my-cluster \
             --aws-region us-east-1 \
             --namespace scaler \
             --deployment-annotation scaler/worker-manager=prod \
             --max-task-concurrency 64

* ``eks_cluster`` may be left out when ``aws_region`` has exactly one EKS cluster: the worker manager finds it.
* ``max_task_concurrency`` caps the workers of every Deployment together, shared in whole pods, and ``-1`` sets no cap.
  The last pod may go past the cap, as with the other worker managers.
  When every Deployment has ``scaler/max-units``, the worker manager tells the scheduler the smaller of this cap and the workers of all the capped pods.
* The worker manager can run in the cluster, as a Deployment of 1 replica behind the Service the pods dial, ``scaler-worker-manager`` in the example above.
* A SIGTERM stops the worker manager alone: the replica counts stay, its pods drain, and in replica mode they dial the next worker manager.

Permissions
-----------

The AWS credentials may call ``eks:DescribeCluster`` on the cluster, and map to a Kubernetes identity through an `EKS access entry <https://docs.aws.amazon.com/eks/latest/userguide/access-entries.html>`_.
Without ``eks_cluster``, they may also call ``eks:ListClusters``.
That identity needs these permissions in ``namespace``:

.. list-table::
   :header-rows: 1

   * - Resource
     - Verbs
     - Unit kind
   * - ``deployments`` (group ``apps``)
     - ``list``
     - both
   * - ``deployments/scale`` (group ``apps``)
     - ``patch``
     - ``replica``
   * - ``pods``
     - ``delete``
     - both
   * - ``jobs`` (group ``batch``)
     - ``list``, ``create``
     - ``job``

The worker manager asks the cluster for each of these at start, and refuses to start if the cluster denies one: the error names each one.

AWS Credentials
---------------

The worker manager signs its tokens for the Kubernetes API with AWS credentials, from the first of:

#. ``aws_access_key_id`` and ``aws_secret_access_key``, with ``aws_session_token`` for temporary credentials.
#. ``aws_credentials_command``: a command that prints the credentials as JSON in the `credential_process format <https://docs.aws.amazon.com/cli/latest/userguide/cli-configure-sourcing-external.html>`_.
   It runs again 5 minutes before the credentials expire, and when the cluster answers 401 or 403.
#. boto3, which finds them in the environment, a profile, or the role of the machine.

Proxy
-----

* ``https_proxy`` carries the requests to EKS and to the API server of the cluster, such as ``http://proxy:3128``.
  boto3 fetches its own credentials, such as those of a role, through the proxy of the environment variables.
* ``no_proxy`` lists the hosts, and the domains of hosts, that bypass it, such as ``.internal,10.0.0.1``.
* Each defaults to the ``HTTPS_PROXY`` or ``NO_PROXY`` environment variable.
* The worker manager makes only HTTPS requests, so it takes no ``http_proxy``.

Troubleshooting
---------------

* ``403`` in the log: the Kubernetes identity lost a permission in the table above after the worker manager started.
* A pod that stays ``0/1`` ready in replica mode got no command: its ``--parent-address`` does not reach the worker manager.
* ``unit ... leaves: no Deployment named ...``: the pod passed another name than its own as ``--unit-id``, or its Deployment lacks the annotation.
* A pod that cannot start, as no node fits it or its image cannot be pulled, holds its place, in replica mode and in job mode: the worker manager starts no other in its stead.
* ``no Deployment ... can run units`` at start: the log lists each refused Deployment with the reason.
