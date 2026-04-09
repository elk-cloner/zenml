from typing import Any, Dict, Optional, Type

from zenml.config.base_settings import BaseSettings
from zenml.integrations.ray import RAY_ORCHESTRATOR_FLAVOR
from zenml.orchestrators import BaseOrchestratorConfig, BaseOrchestratorFlavor


class RayOrchestratorSettings(BaseSettings):
    synchronous: bool = True
    num_cpus: Optional[int] = None
    num_gpus: Optional[int] = None
    memory: Optional[int] = None
    max_retries: Optional[int] = None
    runtime_env: Optional[Dict[str, Any]] = None
    persist_artifacts: bool = True


class RayOrchestratorConfig(BaseOrchestratorConfig, RayOrchestratorSettings):
    kubernetes_namespace: str = "default"
    kubernetes_context: Optional[str] = None
    incluster: bool = False
    ray_image: Optional[str] = None
    head_node_resources: Optional[Dict[str, Any]] = None
    worker_group_specs: Optional[Dict[str, Any]] = None


class RayOrchestratorFlavor(BaseOrchestratorFlavor):
    @property
    def name(self) -> str:
        return RAY_ORCHESTRATOR_FLAVOR

    @property
    def config_class(self) -> Type[RayOrchestratorConfig]:
        return RayOrchestratorConfig

    @property
    def implementation_class(self) -> Type["RayOrchestrator"]:
        from zenml.integrations.ray.orchestrators import RayOrchestrator

        return RayOrchestrator
