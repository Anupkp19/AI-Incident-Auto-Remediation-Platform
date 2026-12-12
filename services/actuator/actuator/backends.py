"""Actuator backends."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any

from iar_common.http import ServiceClient


class SimulatorBackend:
    """Applies changes to the simulated estate served by the tools service (demo / CI)."""

    def __init__(self, tools: ServiceClient):
        self.tools = tools

    async def apply(self, tool: str, target: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
        if tool == "noop":
            return {"applied": False}
        return await self.tools.post_json("/simulator/apply", {"tool": tool, "target": target, "params": params})


class KubernetesBackend:
    """Patches real workloads with the official Kubernetes client (in-cluster service account,
    RBAC limited to deployments in the target namespaces - see deploy/k8s/base/actuator-rbac.yaml).

    Feature flags and database operations are delegated to their owning systems and are
    therefore not implemented here; they raise so the action is recorded as failed."""

    def __init__(self) -> None:
        from kubernetes import client, config  # optional dependency

        try:
            config.load_incluster_config()
        except config.ConfigException:
            config.load_kube_config()
        self.apps = client.AppsV1Api()

    async def apply(self, tool: str, target: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
        return await asyncio.to_thread(self._apply, tool, target, params)

    def _apply(self, tool: str, target: dict[str, Any], params: dict[str, Any]) -> dict[str, Any]:
        name, ns = target["name"], target.get("namespace", "default")
        now = datetime.now(UTC).isoformat()
        if tool == "deploy_service":
            if params.get("operation") == "rollback":
                rs = self._previous_revision_template(name, ns)
                self.apps.patch_namespaced_deployment(name, ns, {"spec": {"template": rs}})
                return {"service": name, "rolled_back": True}
            image = params["image"]
            dep = self.apps.read_namespaced_deployment(name, ns)
            container = dep.spec.template.spec.containers[0].name
            self.apps.patch_namespaced_deployment(name, ns, {"spec": {"template": {"spec": {"containers": [{"name": container, "image": image}]}}}})
            return {"service": name, "image": image}
        if tool == "modify_infra":
            op = params.get("operation", "rolling_restart")
            if op == "scale":
                self.apps.patch_namespaced_deployment_scale(name, ns, {"spec": {"replicas": int(params["replicas"])}})
                return {"service": name, "replicas": int(params["replicas"])}
            patch: dict[str, Any] = {"spec": {"template": {"metadata": {"annotations": {"iar.dev/restartedAt": now}}}}}
            if params.get("memory_limit"):
                dep = self.apps.read_namespaced_deployment(name, ns)
                container = dep.spec.template.spec.containers[0].name
                patch["spec"]["template"]["spec"] = {"containers": [{"name": container, "resources": {"limits": {"memory": params["memory_limit"]}}}]}
            self.apps.patch_namespaced_deployment(name, ns, patch)
            return {"service": name, "operation": op}
        raise NotImplementedError(f"{tool} is delegated to its owning system in the kubernetes backend")

    def _previous_revision_template(self, name: str, ns: str) -> dict[str, Any]:
        from kubernetes import client

        dep = self.apps.read_namespaced_deployment(name, ns)
        selector = ",".join(f"{k}={v}" for k, v in dep.spec.selector.match_labels.items())
        rss = self.apps.list_namespaced_replica_set(ns, label_selector=selector).items
        rss.sort(key=lambda r: int(r.metadata.annotations.get("deployment.kubernetes.io/revision", "0")), reverse=True)
        if len(rss) < 2:
            raise RuntimeError("no previous revision to roll back to")
        tpl = client.ApiClient().sanitize_for_serialization(rss[1].spec.template)
        tpl.get("metadata", {}).get("labels", {}).pop("pod-template-hash", None)
        return tpl
