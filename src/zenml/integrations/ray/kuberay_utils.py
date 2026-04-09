#  Copyright (c) ZenML GmbH 2025. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at:
#
#       https://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
#  or implied. See the License for the specific language governing
#  permissions and limitations under the License.
"""Utilities for building and managing KubeRay RayJob resources."""

import time
from typing import Any, Dict, List, Optional, Tuple

from zenml.logger import get_logger

logger = get_logger(__name__)

KUBERAY_API_GROUP = "ray.io"
KUBERAY_API_VERSION = "v1"
RAYJOB_PLURAL = "rayjobs"

RAYJOB_STATUS_SUCCEEDED = "SUCCEEDED"
RAYJOB_STATUS_FAILED = "FAILED"
RAYJOB_STATUS_STOPPED = "STOPPED"
RAYJOB_TERMINAL_STATUSES = {
    RAYJOB_STATUS_SUCCEEDED,
    RAYJOB_STATUS_FAILED,
    RAYJOB_STATUS_STOPPED,
}


def build_rayjob_manifest(
    name: str,
    namespace: str,
    entrypoint: str,
    image: str,
    environment: Dict[str, str],
    head_node_resources: Optional[Dict[str, str]] = None,
    worker_group_specs: Optional[List[Dict[str, Any]]] = None,
    ttl_seconds_after_finished: Optional[int] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    labels: Optional[Dict[str, str]] = None,
    annotations: Optional[Dict[str, str]] = None,
) -> Dict[str, Any]:
    """Build a KubeRay RayJob custom resource manifest.

    Args:
        name: Name of the RayJob resource.
        namespace: Kubernetes namespace.
        entrypoint: Shell command to run on the head node.
        image: Docker image for head and worker nodes.
        environment: Environment variables for all containers.
        head_node_resources: Resource requests for the head node,
            e.g. {"cpu": "2", "memory": "4Gi"}.
        worker_group_specs: List of worker group configurations. Each
            entry is a dict with keys like "groupName", "replicas",
            "resources" (e.g. {"cpu": "4", "memory": "8Gi"}),
            and optionally "rayStartParams".
        ttl_seconds_after_finished: Seconds to keep the RayJob after
            completion before automatic cleanup.
        runtime_env: Ray runtime environment configuration passed as
            runtimeEnvYAML in the RayJob spec.
        labels: Kubernetes labels for the RayJob resource.
        annotations: Kubernetes annotations for the RayJob resource.

    Returns:
        A dictionary representing the RayJob custom resource.
    """
    env_list = _build_env_list(environment)

    head_resources = head_node_resources or {
        "cpu": "1",
        "memory": "2Gi",
    }

    head_group_spec = {
        "rayStartParams": {
            "dashboard-host": "0.0.0.0",
        },
        "template": {
            "spec": {
                "containers": [
                    {
                        "name": "ray-head",
                        "image": image,
                        "env": env_list,
                        "resources": {
                            "requests": head_resources,
                        },
                    }
                ],
            },
        },
    }

    worker_specs = _build_worker_group_specs(
        image=image,
        env_list=env_list,
        worker_group_specs=worker_group_specs,
    )

    ray_cluster_spec: Dict[str, Any] = {
        "headGroupSpec": head_group_spec,
    }
    if worker_specs:
        ray_cluster_spec["workerGroupSpecs"] = worker_specs

    job_spec: Dict[str, Any] = {
        "entrypoint": entrypoint,
        "shutdownAfterJobFinishes": True,
        "rayClusterSpec": ray_cluster_spec,
    }

    if ttl_seconds_after_finished is not None:
        job_spec["ttlSecondsAfterFinished"] = ttl_seconds_after_finished

    if runtime_env is not None:
        import yaml

        job_spec["runtimeEnvYAML"] = yaml.dump(
            runtime_env, default_flow_style=False
        )

    manifest: Dict[str, Any] = {
        "apiVersion": f"{KUBERAY_API_GROUP}/{KUBERAY_API_VERSION}",
        "kind": "RayJob",
        "metadata": {
            "name": name,
            "namespace": namespace,
        },
        "spec": job_spec,
    }

    if labels:
        manifest["metadata"]["labels"] = labels
    if annotations:
        manifest["metadata"]["annotations"] = annotations

    return manifest


def get_rayjob_status(
    custom_api: Any,
    name: str,
    namespace: str,
) -> Tuple[str, Optional[str]]:
    """Get the status of a KubeRay RayJob.

    Args:
        custom_api: Kubernetes CustomObjectsApi instance.
        name: Name of the RayJob resource.
        namespace: Kubernetes namespace.

    Returns:
        A tuple of (job_status, message). job_status is one of
        PENDING, RUNNING, SUCCEEDED, FAILED, STOPPED.
        message may contain error details.
    """
    response = custom_api.get_namespaced_custom_object(
        group=KUBERAY_API_GROUP,
        version=KUBERAY_API_VERSION,
        namespace=namespace,
        plural=RAYJOB_PLURAL,
        name=name,
    )

    status = response.get("status", {})
    job_status = status.get("jobStatus", "PENDING")
    message = status.get("message")

    return job_status, message


def wait_for_rayjob(
    custom_api: Any,
    name: str,
    namespace: str,
    poll_interval: float = 5.0,
) -> str:
    """Poll a RayJob until it reaches a terminal state.

    Args:
        custom_api: Kubernetes CustomObjectsApi instance.
        name: Name of the RayJob resource.
        namespace: Kubernetes namespace.
        poll_interval: Seconds between status checks.

    Returns:
        The terminal status string (SUCCEEDED, FAILED, or STOPPED).

    Raises:
        RuntimeError: If the RayJob fails or is stopped.
    """
    logger.info(
        "Waiting for RayJob '%s' in namespace '%s' to complete...",
        name,
        namespace,
    )

    while True:
        job_status, message = get_rayjob_status(custom_api, name, namespace)

        if job_status in RAYJOB_TERMINAL_STATUSES:
            if job_status == RAYJOB_STATUS_SUCCEEDED:
                logger.info("RayJob '%s' completed successfully.", name)
            else:
                logger.error(
                    "RayJob '%s' ended with status '%s': %s",
                    name,
                    job_status,
                    message or "no details available",
                )
                raise RuntimeError(
                    f"RayJob '{name}' failed with status "
                    f"'{job_status}': {message}"
                )
            return job_status

        logger.debug(
            "RayJob '%s' status: %s. Checking again in %s seconds.",
            name,
            job_status,
            poll_interval,
        )
        time.sleep(poll_interval)


def delete_rayjob(
    custom_api: Any,
    name: str,
    namespace: str,
) -> None:
    """Delete a KubeRay RayJob resource.

    Args:
        custom_api: Kubernetes CustomObjectsApi instance.
        name: Name of the RayJob resource.
        namespace: Kubernetes namespace.
    """
    try:
        custom_api.delete_namespaced_custom_object(
            group=KUBERAY_API_GROUP,
            version=KUBERAY_API_VERSION,
            namespace=namespace,
            plural=RAYJOB_PLURAL,
            name=name,
        )
        logger.info(
            "Deleted RayJob '%s' from namespace '%s'.", name, namespace
        )
    except Exception:
        logger.warning(
            "Failed to delete RayJob '%s' from namespace '%s'. "
            "It may need manual cleanup.",
            name,
            namespace,
            exc_info=True,
        )


def _build_env_list(
    environment: Dict[str, str],
) -> List[Dict[str, str]]:
    """Convert a dict of environment variables to K8s env list format.

    Args:
        environment: Dictionary of environment variable names to values.

    Returns:
        List of {"name": key, "value": value} dicts.
    """
    return [{"name": k, "value": v} for k, v in environment.items()]


def _build_worker_group_specs(
    image: str,
    env_list: List[Dict[str, str]],
    worker_group_specs: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    """Build KubeRay worker group specifications.

    If no worker_group_specs are provided, creates a single default
    worker group with 1 replica.

    Each entry in worker_group_specs can contain:
        - groupName (str): Name of the worker group.
        - replicas (int): Number of worker replicas.
        - resources (dict): Resource requests, e.g. {"cpu": "4"}.
        - rayStartParams (dict): Ray start parameters.

    Args:
        image: Docker image for worker containers.
        env_list: Environment variables in K8s format.
        worker_group_specs: Optional list of worker group configs.

    Returns:
        List of KubeRay workerGroupSpec dicts.
    """
    if worker_group_specs is None:
        worker_group_specs = [
            {
                "groupName": "default-worker",
                "replicas": 1,
                "resources": {"cpu": "2", "memory": "4Gi"},
            }
        ]

    specs = []
    for group in worker_group_specs:
        group_name = group.get("groupName", "workers")
        replicas = group.get("replicas", 1)
        resources = group.get("resources", {"cpu": "1", "memory": "2Gi"})
        ray_start_params = group.get("rayStartParams", {})

        spec = {
            "groupName": group_name,
            "replicas": replicas,
            "rayStartParams": ray_start_params,
            "template": {
                "spec": {
                    "containers": [
                        {
                            "name": f"ray-worker-{group_name}",
                            "image": image,
                            "env": env_list,
                            "resources": {
                                "requests": resources,
                            },
                        }
                    ],
                },
            },
        }
        specs.append(spec)

    return specs


def create_rayjob(custom_api, namespace, manifest) -> None:
    custom_api.create_namespaced_custom_object(
        group=KUBERAY_API_GROUP,
        version=KUBERAY_API_VERSION,
        namespace=namespace,
        plural=RAYJOB_PLURAL,
        body=manifest,
    )
