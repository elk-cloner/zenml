import argparse

import ray

from zenml.client import Client
from zenml.integrations.kubernetes.orchestrators.dag_runner import (
    DagRunner,
    InterruptMode,
    Node,
    NodeStatus,
)
from zenml.logger import get_logger

logger = get_logger(__name__)


def parse_args() -> argparse.Namespace:
    """Parse entrypoint arguments.

    Returns:
        Parsed args.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--snapshot_id", type=str, required=True)
    parser.add_argument("--run_id", type=str, required=False)
    return parser.parse_args()


def main():
    args = parse_args()
    client = Client()
    snapshot = client.get_snapshot(args.snapshot_id)

    ray.init(address="auto")
    logger.info(f"Ray initialized. Resources: {ray.cluster_resources()}")

    nodes = [
        Node(id=step_name, upstream_nodes=step.spec.upstream_steps)
        for step_name, step in snapshot.step_configurations.items()
    ]
    logger.info(f"Pipeline has {len(nodes)} steps: {[n.id for n in nodes]}")

    # Placeholder: just log and exit
    for node in nodes:
        logger.info(f"Would run step: {node.id}")

    ray.shutdown()
