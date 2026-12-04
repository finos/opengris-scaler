import asyncio
import dataclasses
import functools
import json
import logging
import math
import os
import shlex
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

try:
    import boto3
    from orb.sdk.exceptions import NotFoundError
    from packaging.requirements import Requirement
    from packaging.utils import canonicalize_name
except ModuleNotFoundError as exc:
    raise ModuleNotFoundError('execute "pip install opengris-scaler[orb]" to use ORB AWS EC2 worker Manager') from exc

from scaler.config.section.orb_aws_ec2_worker_manager import ORBAWSEC2WorkerManagerConfig
from scaler.config.types.address import AddressConfig
from scaler.utility.event_loop import register_event_loop, run_task_forever
from scaler.utility.process_bootstrap import bootstrap_process
from scaler.worker_manager.cloud.child_command import (
    CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS,
    child_link_arguments,
    format_capabilities,
    load_requirements_content,
)
from scaler.worker_manager.mixins import UnitHandle, UnitProvisioner
from scaler.worker_manager.runner import WorkerManagerRunner

logger = logging.getLogger(__name__)

ORB_AWS_EC2_POLLING_INTERVAL_SECONDS = 5
ORB_AWS_EC2_MAX_POLLING_ATTEMPTS = 60

# The statuses that end an ORB 1.8.5 return request without returning the instance.
ORB_AWS_EC2_FAILED_RETURN_STATUSES = {"failed", "cancelled", "partial", "timeout"}
ORB_AWS_EC2_COMPLETED_RETURN_STATUS = "complete"


def _extract_git_url_and_branch(requirements_content: str) -> Optional[Tuple[str, str]]:
    """Return (clone_url, branch) for the opengris-scaler git+ requirement, or None.

    Only PEP 508 VCS form is supported: name @ git+<url>[@branch]
      opengris-scaler @ git+https://github.com/org/repo.git@main      -> ("https://github.com/org/repo.git", "main")
      opengris-scaler @ git+ssh://git@github.com/org/repo.git@main    -> ("ssh://git@github.com/org/repo.git", "main")
      opengris-scaler @ git+https://TOKEN@github.com/org/repo.git     -> ("https://TOKEN@github.com/org/repo.git", "")
    """
    for line in requirements_content.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.startswith("-"):
            continue
        try:
            # Strip env markers before parsing: Requirement chokes on @branch when a
            # "; marker" follows (e.g. "pkg @ git+https://.../repo.git@main; python_version<'3.9'").
            req = Requirement(line.partition(";")[0].rstrip())
        except Exception:
            continue
        if canonicalize_name(req.name) != "opengris-scaler" or not req.url or not req.url.startswith("git+"):
            continue
        parsed = urlsplit(req.url)
        at_idx = parsed.path.find("@")
        if at_idx >= 0:
            branch = parsed.path[at_idx + 1 :]
            url = urlunsplit(parsed._replace(scheme=parsed.scheme[4:], path=parsed.path[:at_idx], fragment=""))
            return url, branch
        return urlunsplit(parsed._replace(scheme=parsed.scheme[4:], fragment="")), ""
    return None


class ORBWorkerProvisioner(UnitProvisioner):
    """One unit is one EC2 instance, launched from a template of its own.

    ORB sets the user data per template, and each instance must carry its own unit id, so each unit gets a template.
    A handle is (template id, instance id).
    """

    def __init__(
        self,
        max_instances: int,
        sdk: Any,
        template_kwargs: Dict[str, Any],
        user_data_for_unit: Callable[[str], str],
        workers_per_instance: int,
        startup_timeout_seconds: int,
    ) -> None:
        self._max_instances = max_instances
        self._sdk = sdk
        self._template_kwargs = template_kwargs
        self._user_data_for_unit = user_data_for_unit
        self._workers_per_instance = workers_per_instance
        self._startup_timeout_seconds = startup_timeout_seconds

    async def create_unit(self, unit_id: str) -> UnitHandle:
        template_id = f"opengris-orb-{unit_id}"
        await self._sdk.create_template(
            template_id=template_id,
            name=template_id,
            max_instances=1,
            user_data=self._user_data_for_unit(unit_id),
            **self._template_kwargs,
        )
        try:
            await self._sdk.validate_template(template_id=template_id)
            instance_id = await self._request_instance(template_id)
        except BaseException:
            await self._sdk.delete_template(template_id=template_id)
            raise
        return template_id, instance_id

    async def _request_instance(self, template_id: str) -> str:
        logger.info(f"submitting ORB machine request for template {template_id}...")
        create_response = await self._sdk.create_request(template_id=template_id, count=1)

        request_id = create_response.get("created_request_id") if isinstance(create_response, dict) else None
        if not request_id:
            raise RuntimeError(f"ORB create_request returned no request ID. Response: {create_response}")

        logger.info(f"ORB request {request_id} submitted, polling for its instance ID...")
        timeout_seconds = ORB_AWS_EC2_MAX_POLLING_ATTEMPTS * ORB_AWS_EC2_POLLING_INTERVAL_SECONDS
        for _ in range(ORB_AWS_EC2_MAX_POLLING_ATTEMPTS):
            await asyncio.sleep(ORB_AWS_EC2_POLLING_INTERVAL_SECONDS)

            status_response = await self._sdk.get_request_status(request_ids=[request_id])
            requests = status_response.get("requests", []) if isinstance(status_response, dict) else []
            if not requests:
                continue

            req = requests[0] if isinstance(requests[0], dict) else {}
            machine_ids = req.get("machine_ids", [])
            if machine_ids:
                logger.info(f"ORB request {request_id}: instance {machine_ids[0]} ready")
                return machine_ids[0]

            status = req.get("status", "")
            if status.lower() in {"failed", "error", "cancelled", "canceled"}:
                raise RuntimeError(f"ORB request {request_id} reached terminal status '{status}' with no instance")

        raise TimeoutError(f"ORB request {request_id} timed out after {timeout_seconds:.0f}s with no instance")

    async def destroy_unit(self, handle: UnitHandle) -> None:
        """Return the instance, then delete its template. Each step reads ORB's state first, so a retry resumes."""
        assert isinstance(handle, tuple)
        template_id, instance_id = handle
        await self._return_instance(instance_id)

        try:
            await self._sdk.delete_template(template_id=template_id)
        except NotFoundError:
            logger.info(f"template {template_id} is already deleted")
        logger.info(f"returned instance {instance_id}")

    async def _return_instance(self, instance_id: str) -> None:
        """Return the instance unless ORB holds a return of it already, then wait for that return to complete.

        ORB refuses a second return of a machine that has one, and keeps a failed return without raising it.
        """
        try:
            machine = await self._sdk.get_machine(machine_id=instance_id)
        except NotFoundError:
            logger.warning(f"ORB has no record of instance {instance_id}: nothing to return")
            return

        request_id = machine.get("return_request_id")
        if request_id is None:
            request_id = await self._create_return_request(instance_id, force_return=False)

        status = await self._wait_for_return(request_id)
        if status == ORB_AWS_EC2_COMPLETED_RETURN_STATUS:
            return

        await self._create_return_request(instance_id, force_return=True)
        raise RuntimeError(
            f"ORB return request {request_id} of instance {instance_id} ended {status!r}, returning again"
        )

    async def _create_return_request(self, instance_id: str, force_return: bool) -> str:
        response = await self._sdk.create_return_request(machine_ids=[instance_id], force_return=force_return)
        request_ids = response.get("created_request_ids") if isinstance(response, dict) else None
        if not request_ids:
            raise RuntimeError(f"ORB create_return_request returned no request ID. Response: {response}")
        return request_ids[0]

    async def _wait_for_return(self, request_id: str) -> str:
        """Poll the return request until it completes or fails, and return its status."""
        for _ in range(ORB_AWS_EC2_MAX_POLLING_ATTEMPTS):
            status_response = await self._sdk.get_request_status(request_ids=[request_id])
            requests = status_response.get("requests", []) if isinstance(status_response, dict) else []
            status = requests[0].get("status", "") if requests and isinstance(requests[0], dict) else ""
            if status == ORB_AWS_EC2_COMPLETED_RETURN_STATUS or status in ORB_AWS_EC2_FAILED_RETURN_STATUSES:
                return status

            await asyncio.sleep(ORB_AWS_EC2_POLLING_INTERVAL_SECONDS)

        timeout_seconds = ORB_AWS_EC2_MAX_POLLING_ATTEMPTS * ORB_AWS_EC2_POLLING_INTERVAL_SECONDS
        raise TimeoutError(f"ORB return request {request_id} did not end within {timeout_seconds:.0f}s")

    def max_units(self) -> int:
        return self._max_instances

    def task_concurrency_per_unit(self) -> int:
        return self._workers_per_instance

    def startup_timeout_seconds(self) -> int:
        return self._startup_timeout_seconds

    def drain_deadline_margin_seconds(self) -> int:
        return CHILD_DRAIN_TIMEOUT_MARGIN_SECONDS


class ORBAWSEC2WorkerManager:
    def __init__(self, config: ORBAWSEC2WorkerManagerConfig) -> None:
        self._config = config
        self._worker_scheduler_address = config.worker_manager_config.effective_worker_scheduler_address
        self._event_loop = config.worker_config.event_loop
        self._logging_paths = config.logging_config.paths
        self._logging_level = config.logging_config.level
        self._logging_config_file = config.logging_config.config_file

        self._runner: Optional[WorkerManagerRunner] = None

        self._ec2: Any
        self._created_security_group_id: Optional[str] = None
        self._created_key_name: Optional[str] = None
        self._cleaned_up = False
        self._subnet_id: Optional[str] = None

        if config.image_id is None:
            requirements_txt = config.python_worker_environment.requirements_txt
            assert requirements_txt is not None
            requirements_content = load_requirements_content(requirements_txt)
            self._validate_requirements(requirements_content)

    def _build_app_config(self) -> Dict[str, Any]:
        region = self._config.aws_region
        return {
            "provider": {
                "selection_policy": "FIRST_AVAILABLE",
                "providers": [
                    {
                        "name": "aws-default",
                        "type": "aws",
                        "enabled": True,
                        "priority": 1,
                        # profile must be set explicitly: ORB's config pipeline starts from
                        # aws_defaults.json (which has profile="default") and deep-merges our dict
                        # on top. Omitting profile here lets "default" leak through, which breaks
                        # environments that rely on the EC2 instance role credential chain.
                        "config": {"region": region, "profile": self._config.aws_profile},
                    }
                ],
            },
            "storage": {"type": "json"},
        }

    async def _setup(self, sdk: Any) -> None:
        region = self._config.aws_region
        self._ec2 = boto3.client("ec2", region_name=region)
        self._subnet_id = self._config.subnet_id or self._discover_default_subnet()

        workers_per_instance = self._discover_vcpu_count(self._config.instance_type)
        mtc = self._config.worker_manager_config.max_task_concurrency
        max_instances = math.ceil(mtc / workers_per_instance) if mtc != -1 else -1
        logger.info(
            f"ORB instance type {self._config.instance_type!r}: {workers_per_instance} vCPUs/instance, "
            f"max_task_concurrency={mtc} -> max_instances={max_instances}"
        )

        resource_id = os.urandom(8).hex()

        security_group_ids = self._config.security_group_ids
        if not security_group_ids:
            self._create_security_group(resource_id)
            security_group_ids = [self._created_security_group_id]

        key_name = self._config.key_name
        if not key_name:
            self._create_key_pair(resource_id)
            key_name = self._created_key_name

        image_id = self._config.image_id or self._discover_latest_al2023_ami()

        template_kwargs: Dict[str, Any] = dict(
            image_id=image_id,
            provider_api="RunInstances",
            instance_type=self._config.instance_type,
            provider_name="aws-default",
            machine_types={self._config.instance_type: 1},
            subnet_ids=[self._subnet_id],
            security_group_ids=security_group_ids,
            key_name=key_name,
            tags=self._config.instance_tags,
        )
        if self._config.debug_dump_path is not None:
            self._dump_debug_state(self._config.debug_dump_path, resource_id, template_kwargs)

        def create_provisioner(children_address: AddressConfig) -> ORBWorkerProvisioner:
            return ORBWorkerProvisioner(
                max_instances=max_instances,
                sdk=sdk,
                template_kwargs=template_kwargs,
                user_data_for_unit=functools.partial(
                    self._create_user_data, workers_per_instance=workers_per_instance, children_address=children_address
                ),
                workers_per_instance=workers_per_instance,
                startup_timeout_seconds=self._config.cloud_children_config.unit_startup_timeout_seconds,
            )

        children_address = self._config.worker_manager_config.children_address
        assert children_address is not None
        self._runner = WorkerManagerRunner(
            name="worker_manager_orb_aws_ec2",
            worker_manager_config=self._config.worker_manager_config,
            heartbeat_interval_seconds=self._config.worker_config.heartbeat_interval_seconds,
            capabilities=self._config.worker_config.per_worker_capabilities.capabilities,
            create_provisioner=create_provisioner,
            children_address=children_address,
            io_threads=self._config.worker_config.io_threads,
        )

    def run(self) -> None:
        self._loop = asyncio.new_event_loop()
        run_task_forever(self._loop, self._run(), cleanup_callback=self._cleanup)

    async def _run(self) -> None:
        register_event_loop(self._event_loop)

        try:
            from orb.config.managers.configuration_manager import ConfigurationManager
            from orb.infrastructure.di.container import get_container

            # Import from the typed submodule directly: the top-level orb package lacks py.typed,
            # so its __init__.py re-exports carry no types.
            from orb.sdk.client import ORBClient as orb
        except ModuleNotFoundError as exc:
            raise ModuleNotFoundError(
                'execute "pip install opengris-scaler[orb]" to use ORB AWS EC2 worker Manager'
            ) from exc

        app_config = self._build_app_config()

        # ORB bug: create_aws_strategy() uses get_container() (the process-global DI singleton)
        # instead of the per-client container, so it reads region="us-east-1" from aws_defaults.json.
        # Pre-seed the global container so AWSClient resolves the correct region.
        get_container().register_instance(ConfigurationManager, ConfigurationManager(config_dict=app_config))
        os.environ["AWS_DEFAULT_REGION"] = self._config.aws_region
        async with orb(app_config=app_config) as sdk:
            # bootstrap_process is called after the ORB context is entered because ORB reconfigures
            # the root logger during __aenter__, which would otherwise suppress scaler log output.
            bootstrap_process(self._logging_paths, self._logging_config_file, self._logging_level)
            await self._setup(sdk)
            assert self._runner is not None
            try:
                await self._runner.run_in_loop(self._loop)
            except asyncio.CancelledError:
                pass

    def _cleanup(self) -> None:
        if self._cleaned_up:
            return
        self._cleaned_up = True

        if self._runner is not None:
            self._runner.cleanup()

        logger.info("Starting cleanup of AWS resources...")

        if self._created_security_group_id is not None:
            try:
                logger.info(f"Deleting AWS security group: {self._created_security_group_id}")
                self._ec2.delete_security_group(GroupId=self._created_security_group_id)
            except Exception as e:
                logger.warning(f"Failed to delete security group {self._created_security_group_id}: {e}")

        if self._created_key_name is not None:
            try:
                logger.info(f"Deleting AWS key pair: {self._created_key_name}")
                self._ec2.delete_key_pair(KeyName=self._created_key_name)
            except Exception as e:
                logger.warning(f"Failed to delete key pair {self._created_key_name}: {e}")

        logger.info("Cleanup completed.")

    def __del__(self) -> None:
        self._cleanup()

    def _dump_debug_state(self, dump_dir: str, template_id: str, template_kwargs: Dict[str, Any]) -> None:
        config_path = os.path.join(dump_dir, f"orb_debug_config_{template_id}.json")
        template_path = os.path.join(dump_dir, f"orb_debug_template_{template_id}.json")
        with open(config_path, "w") as f:
            json.dump(dataclasses.asdict(self._config), f, indent=2, default=str)
        with open(template_path, "w") as f:
            json.dump(template_kwargs, f, indent=2, default=str)
        logger.info(f"[DEBUG] Dumped config to {config_path} and template to {template_path}")

    def _create_user_data(self, unit_id: str, workers_per_instance: int, children_address: AddressConfig) -> str:
        worker_config = self._config.worker_config
        worker_manager_config = self._config.worker_manager_config

        script = "#!/bin/bash\n"

        if self._config.image_id is None:
            python_version = self._config.python_worker_environment.python_version
            requirements_txt = self._config.python_worker_environment.requirements_txt
            assert requirements_txt is not None
            requirements_content = load_requirements_content(requirements_txt)

            # User data runs as root so no sudo is needed.
            # set -e ensures any install failure aborts the script rather than launching a broken worker.
            git_info = _extract_git_url_and_branch(requirements_content)
            if git_info is not None:
                clone_url, clone_branch = git_info
                clone_cmd = (
                    f"git clone -b {shlex.quote(clone_branch)} --depth 1 {shlex.quote(clone_url)} /opt/scaler-src"
                    if clone_branch
                    else f"git clone --depth 1 {shlex.quote(clone_url)} /opt/scaler-src"
                )
                # AL2023 ships GCC 11 which lacks C++23 <expected>; gcc14 is required.
                # Cap'n Proto is not in the AL2023 repos and must be built from source.
                # Static libuv.a on AL2023 is not compiled with -fPIC, so we use the
                # shared libuv from libuv-devel and disable CMake's find_package for it,
                # letting pkg-config locate the shared library instead.
                cmake_args = (
                    "-DCMAKE_C_COMPILER=/usr/bin/gcc14-gcc"
                    " -DCMAKE_CXX_COMPILER=/usr/bin/gcc14-g++"
                    " -DCMAKE_DISABLE_FIND_PACKAGE_libuv=TRUE"
                )
                script += f"""set -e
dnf update -y
dnf install -y git gcc14 gcc14-c++ gcc14-libstdc++-devel autoconf automake libtool libuv-devel perl
{clone_cmd}
cd /opt/scaler-src
CC=/usr/bin/gcc14-gcc CXX=/usr/bin/gcc14-g++ bash scripts/library_tool.sh capnp download
CC=/usr/bin/gcc14-gcc CXX=/usr/bin/gcc14-g++ bash scripts/library_tool.sh capnp compile
bash scripts/library_tool.sh capnp install

# compile openssl because we need static library
CC=/usr/bin/gcc14-gcc CXX=/usr/bin/gcc14-g++ bash scripts/library_tool.sh openssl download
CC=/usr/bin/gcc14-gcc CXX=/usr/bin/gcc14-g++ bash scripts/library_tool.sh openssl compile
bash scripts/library_tool.sh openssl install
cd /
echo '/usr/local/lib' > /etc/ld.so.conf.d/local.conf
ldconfig
curl -LsSf https://astral.sh/uv/install.sh | sh
source /root/.local/bin/env
uv venv --python {python_version} /opt/opengris-scaler
source /opt/opengris-scaler/bin/activate
cat > /tmp/requirements.txt << 'REQUIREMENTS_EOF'
{requirements_content}
REQUIREMENTS_EOF
PKG_CONFIG_PATH=/usr/local/lib/pkgconfig \\
CMAKE_ARGS='{cmake_args}' \\
  uv pip install -r /tmp/requirements.txt
ln -sf /opt/opengris-scaler/bin/scaler_* /usr/local/bin/
set +e

"""
            else:
                script += f"""set -e
dnf update -y
curl -LsSf https://astral.sh/uv/install.sh | sh
source /root/.local/bin/env
uv venv --python {python_version} /opt/opengris-scaler
source /opt/opengris-scaler/bin/activate
cat > /tmp/requirements.txt << 'REQUIREMENTS_EOF'
{requirements_content}
REQUIREMENTS_EOF
uv pip install -r /tmp/requirements.txt
ln -sf /opt/opengris-scaler/bin/scaler_* /usr/local/bin/
set +e

"""

        backend_prefix = f"SCALER_NETWORK_BACKEND={self._config.network_backend.name} "
        wm_id = shlex.quote(str(worker_manager_config.worker_manager_id))
        link_arguments = child_link_arguments(
            children_address,
            self._config.cloud_children_config,
            unit_id,
            workers_per_instance,
            worker_manager_config.drain_timeout_seconds,
        )
        script += f"""{backend_prefix}nohup scaler_worker_manager baremetal_native {self._worker_scheduler_address!r} \\
    {link_arguments} \\
    --worker-type ORB \\
    --worker-manager-id {wm_id} \\
    --per-worker-task-queue-size {worker_config.per_worker_task_queue_size} \\
    --heartbeat-interval-seconds {worker_config.heartbeat_interval_seconds} \\
    --task-timeout-seconds {worker_config.task_timeout_seconds} \\
    --garbage-collect-interval-seconds {worker_config.garbage_collect_interval_seconds} \\
    --death-timeout-seconds {worker_config.death_timeout_seconds} \\
    --trim-memory-threshold-bytes {worker_config.trim_memory_threshold_bytes} \\
    --event-loop {self._config.worker_config.event_loop} \\
    --io-threads {self._config.worker_config.io_threads}"""

        if worker_config.hard_processor_suspend:
            script += " \\\n    --hard-processor-suspend"

        if worker_manager_config.object_storage_address:
            script += f" \\\n    --object-storage-address {worker_manager_config.object_storage_address!r}"

        capabilities = worker_config.per_worker_capabilities.capabilities
        if capabilities:
            cap_str = format_capabilities(capabilities)
            if cap_str.strip():
                script += f" \\\n    --per-worker-capabilities {cap_str}"

        script += " > /var/log/opengris-scaler.log 2>&1 &\n"

        return script

    def _discover_vcpu_count(self, instance_type: str) -> int:
        response = self._ec2.describe_instance_types(InstanceTypes=[instance_type])
        instance_types = response.get("InstanceTypes", [])
        if not instance_types:
            raise RuntimeError(f"Could not retrieve instance type info for {instance_type!r}.")
        return instance_types[0]["VCpuInfo"]["DefaultVCpus"]

    def _discover_latest_al2023_ami(self) -> str:
        response = self._ec2.describe_images(
            Filters=[
                {"Name": "name", "Values": ["al2023-ami-2023.*-kernel-*-x86_64"]},
                {"Name": "root-device-type", "Values": ["ebs"]},
                {"Name": "virtualization-type", "Values": ["hvm"]},
            ],
            Owners=["amazon"],
        )
        images: List[Dict[str, Any]] = response.get("Images", [])
        if not images:
            raise RuntimeError("No AL2023 AMI found in the current region.")
        images.sort(key=lambda img: img["CreationDate"], reverse=True)
        ami_id = images[0]["ImageId"]
        logger.info(f"Auto-discovered latest AL2023 AMI: {ami_id}")
        return ami_id

    def _discover_default_subnet(self) -> str:
        vpcs = self._ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])
        if not vpcs["Vpcs"]:
            raise RuntimeError("No default VPC found, and no subnet_id provided.")
        default_vpc_id = vpcs["Vpcs"][0]["VpcId"]

        subnets = self._ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [default_vpc_id]}])
        if not subnets["Subnets"]:
            raise RuntimeError(f"No subnets found in default VPC {default_vpc_id}.")

        subnet_id = subnets["Subnets"][0]["SubnetId"]
        logger.info(f"Auto-discovered subnet_id: {subnet_id}")
        return subnet_id

    def _create_security_group(self, template_id: str) -> None:
        subnet_response = self._ec2.describe_subnets(SubnetIds=[self._subnet_id])
        vpc_id = subnet_response["Subnets"][0]["VpcId"]

        group_name = f"opengris-orb-sg-{template_id}"
        sg_response = self._ec2.create_security_group(
            Description="Temporary security group created for OpenGRIS ORB worker manager",
            GroupName=group_name,
            VpcId=vpc_id,
        )
        self._created_security_group_id = sg_response["GroupId"]
        logger.info(f"Created security group with ID: {self._created_security_group_id}")

    def _create_key_pair(self, template_id: str) -> None:
        key_name = f"opengris-orb-key-{template_id}"
        self._ec2.create_key_pair(KeyName=key_name)
        self._created_key_name = key_name
        logger.info(f"Created key pair: {key_name}")

    @staticmethod
    def _validate_requirements(requirements_content: str) -> None:
        found_scaler = False
        for line in requirements_content.splitlines():
            line = line.strip()
            if not line or line.startswith("#") or line.startswith("-"):
                continue
            try:
                req = Requirement(line)
                if canonicalize_name(req.name) == "opengris-scaler":
                    found_scaler = True
            except Exception:
                if "://" not in line:
                    raise ValueError(f"Invalid requirement line that would cause pip to fail: {line!r}")

        if not found_scaler:
            raise ValueError(
                "The requirements file must include the 'opengris-scaler' package. "
                "Workers will fail to start without it."
            )
