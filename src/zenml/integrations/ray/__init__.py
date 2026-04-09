#  Copyright (c) ZenML GmbH 2022. All Rights Reserved.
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
"""Initialization of the Ray integration.

The Ray integration allows the use of Ray for distributed computing
and orchestration of ZenML pipelines.
"""
from typing import List, Type

from zenml.integrations.constants import RAY
from zenml.integrations.integration import Integration
from zenml.stack import Flavor


RAY_ORCHESTRATOR_FLAVOR = "ray"


class RayIntegration(Integration):
    """Definition of Ray integration for ZenML."""

    NAME = RAY
    REQUIREMENTS = ["ray[default]>=2.0,<3", "kubernetes>=21.7,<26"]

    @classmethod
    def flavors(cls) -> List[Type[Flavor]]:
        """Declare the stack component flavors for the ray integration.

        Returns:
            List of stack component flavors for this integration.
        """
        from zenml.integrations.ray.flavors import (
            RayOrchestratorFlavor,
        )

        return [
            RayOrchestratorFlavor,
        ]
