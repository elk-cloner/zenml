import os
import random
import re
from typing import TYPE_CHECKING, Dict, List, Optional, cast

from kubernetes import client as k8s_client
from kubernetes import config as k8s_config

from zenml.integrations.ray import kuberay_utils
from zenml.integrations.ray.flavors.ray_orchestrator_flavor import (
    RayOrchestratorConfig,
    RayOrchestratorSettings,
)
from zenml.integrations.ray.orchestrators.ray_orchestrator_entrypoint_configuration import (
    RayOrchestratorEntrypointConfiguration,
)
from zenml.logger import get_logger
from zenml.orchestrators import ContainerizedOrchestrator
from zenml.orchestrators.base_orchestrator import SubmissionResult

ENV_ZENML_RAY_RUN_ID = "ZENML_RAY_RUN_ID"

logger = get_logger(__name__)

if TYPE_CHECKING:
    from zenml.models import (
        PipelineRunResponse,
        PipelineSnapshotResponse,
    )
    from zenml.stack import Stack


class RayOrchestrator(ContainerizedOrchestrator):
    """Orchestrator for running pipelines on Ray."""

    _k8s_client: Optional[k8s_client.ApiClient] = None

    @property
    def config(self) -> RayOrchestratorConfig:
        """Returns the `RayOrchestratorConfig` config.

        Returns:
            The configuration.
        """
        return cast(RayOrchestratorConfig, self._config)

    @property
    def settings_class(self) -> type:
        """Settings class for the Ray orchestrator.

        Returns:
            The settings class.
        """
        return RayOrchestratorSettings

    def submit_pipeline(
        self,
        snapshot: "PipelineSnapshotResponse",
        stack: "Stack",
        base_environment: Dict[str, str],
        step_environments: Dict[str, Dict[str, str]],
        placeholder_run: Optional["PipelineRunResponse"] = None,
    ) -> Optional[SubmissionResult]:
        command = (
            RayOrchestratorEntrypointConfiguration.get_entrypoint_command()
        )
        args = RayOrchestratorEntrypointConfiguration.get_entrypoint_arguments(
            snapshot_id=snapshot.id,
            run_id=placeholder_run.id if placeholder_run else None,
        )

        result = self._submit_orchestrator_job(
            snapshot=snapshot,
            command=command,
            args=args,
            environment=base_environment,
            placeholder_run=placeholder_run,
        )

        return result

    def _submit_orchestrator_job(
        self,
        snapshot: "PipelineSnapshotResponse",
        command: List[str],
        args: List[str],
        environment: Dict[str, str],
        placeholder_run: Optional["PipelineRunResponse"] = None,
    ) -> Optional[SubmissionResult]:
        settings = cast(
            RayOrchestratorSettings, self.get_settings(snapshot)
        )

        try:
            image = self.get_image(snapshot=snapshot)
        except KeyError:
            invocation_id = next(iter(snapshot.step_configurations))
            image = self.get_image(snapshot=snapshot, step_name=invocation_id)

        job_name = self._get_job_name(
            pipeline_name=snapshot.pipeline_configuration.name
        )

        entrypoint = " ".join(command + args)

        ray_job_manifest = kuberay_utils.build_rayjob_manifest(
            name=job_name,
            namespace=self.config.kubernetes_namespace,
            entrypoint=entrypoint,
            image=image,
            environment=environment,
            head_node_resources=self.config.head_node_resources,
            worker_group_specs=self.config.worker_group_specs,
            runtime_env=settings.runtime_env,
        )

        kuberay_utils.create_rayjob(
            custom_api=self._k8s_custom_api,
            namespace=self.config.kubernetes_namespace,
            manifest=ray_job_manifest,
        )

        if settings.synchronous:

            def _wait_for_run_to_finish() -> None:
                logger.info("Waiting for RayJob '%s' to finish...", job_name)
                kuberay_utils.wait_for_rayjob(
                    custom_api=self._k8s_custom_api,
                    name=job_name,
                    namespace=self.config.kubernetes_namespace,
                )

            return SubmissionResult(
                wait_for_completion=_wait_for_run_to_finish
            )

        return None

    def get_orchestrator_run_id(self):
        return os.environ[ENV_ZENML_RAY_RUN_ID]

    def _get_job_name(self, pipeline_name: str) -> str:
        random_suffix = "".join(random.choices("0123456789abcdef", k=8))
        sanitized_name = re.sub(r"[^a-z0-9-]", "-", pipeline_name.lower())
        sanitized_name = re.sub(r"-+", "-", sanitized_name).strip("-")
        job_name = f"ray-{sanitized_name}-{random_suffix}"[:63].rstrip("-")
        return job_name

    def get_kube_client(self, incluster=None):
        if incluster is None:
            incluster = self.config.incluster

        if self._k8s_client:
            return self._k8s_client

        if incluster:
            k8s_config.load_incluster_config()
        else:
            k8s_config.load_kube_config(context=self.config.kubernetes_context)

        self._k8s_client = k8s_client.ApiClient()
        return self._k8s_client

    @property
    def _k8s_custom_api(self) -> k8s_client.CustomObjectsApi:
        return k8s_client.CustomObjectsApi(self.get_kube_client())
