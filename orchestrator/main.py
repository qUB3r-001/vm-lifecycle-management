import asyncio
import abc
import os
import httpx
import logging
import random
from typing import Dict, Any, Optional
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("Orchestrator")

app = FastAPI(title="Saga Platform Control Plane Engine")
OPENSTACK_ENDPOINT = os.getenv("OPENSTACK_ENDPOINT", "http://localhost:8081")

FLAVORS = {
    "m1.tiny": {"vcpus": 1, "ram": 1024},
    "m1.small": {"vcpus": 2, "ram": 2048},
    "m1.medium": {"vcpus": 4, "ram": 4096},
    "m1.large": {"vcpus": 8, "ram": 8192},
}


class EventBroker(abc.ABC):
    @abc.abstractmethod
    async def publish(self, topic: str, message: dict):
        pass

    @abc.abstractmethod
    async def consume(self, topic: str, callback):
        pass


class AsyncioQueueBroker(EventBroker):
    def __init__(self):
        self.channels: Dict[str, asyncio.Queue] = {}

    async def publish(self, topic: str, message: dict):
        if topic not in self.channels:
            self.channels[topic] = asyncio.Queue()
        await self.channels[topic].put(message)

    async def consume(self, topic: str, callback):
        if topic not in self.channels:
            self.channels[topic] = asyncio.Queue()
        while True:
            msg = await self.channels[topic].get()
            asyncio.create_task(callback(msg))
            self.channels[topic].task_done()


broker = AsyncioQueueBroker()
ORCHESTRATOR_DB: Dict[str, Dict[str, Any]] = {}


class ProvisionRequest(BaseModel):
    vm_name: str
    flavor: str
    storage_size_gb: int


async def safe_http_call(
    method: str, uri: str, body: Optional[dict] = None
) -> httpx.Response:
    async with httpx.AsyncClient() as client:
        url = f"{OPENSTACK_ENDPOINT}{uri}"
        for _ in range(3):
            try:
                if method == "POST":
                    r = await client.post(url, json=body, timeout=2.0)
                elif method == "DELETE":
                    r = await client.delete(url, timeout=2.0)
                else:
                    r = await client.get(url, timeout=2.0)
                if r.status_code in [200, 202, 204]:
                    return r
            except Exception:
                pass
            await asyncio.sleep(0.1)
        raise RuntimeError(f"Service connection fault: {uri}")


class SagaOrchestrator:
    @staticmethod
    async def start_orchestration(event: dict):
        orch_id = event["orch_id"]
        meta = ORCHESTRATOR_DB.get(orch_id)
        if not meta:
            return
        try:
            res = await safe_http_call(
                "POST", "/neutron/floatingips", {"vm_name": meta["vm_name"]}
            )
            meta["floating_ip"] = res.json()["floating_ip"]
            meta["state"] = "NETWORK_ALLOCATED"
            await broker.publish("vm.lifecycle.provision_storage", {"orch_id": orch_id})
        except Exception as e:
            await broker.publish(
                "vm.lifecycle.rollback",
                {
                    "orch_id": orch_id,
                    "reason": str(e),
                    "floating_ip": meta.get("floating_ip"),
                    "volume_id": meta.get("volume_id"),
                    "server_id": meta.get("server_id"),
                },
            )

    @staticmethod
    async def allocate_storage(event: dict):
        orch_id = event["orch_id"]
        meta = ORCHESTRATOR_DB.get(orch_id)
        if not meta:
            return
        try:
            res = await safe_http_call(
                "POST", "/cinder/volumes", {"size_gb": meta["storage_size_gb"]}
            )
            meta["volume_id"] = res.json()["volume_id"]
            meta["state"] = "STORAGE_PROVISIONING"
            for _ in range(5):
                await asyncio.sleep(1)
                chk = await safe_http_call(
                    "GET", f"/cinder/volumes/{meta['volume_id']}"
                )
                if chk.json()["status"] == "AVAILABLE":
                    meta["state"] = "STORAGE_ALLOCATED"
                    await broker.publish(
                        "vm.lifecycle.provision_compute", {"orch_id": orch_id}
                    )
                    return
            raise TimeoutError("Cinder volume readiness timed out.")
        except Exception as e:
            await broker.publish(
                "vm.lifecycle.rollback",
                {
                    "orch_id": orch_id,
                    "reason": str(e),
                    "floating_ip": meta.get("floating_ip"),
                    "volume_id": meta.get("volume_id"),
                    "server_id": meta.get("server_id"),
                },
            )

    @staticmethod
    async def allocate_compute(event: dict):
        orch_id = event["orch_id"]
        meta = ORCHESTRATOR_DB.get(orch_id)
        if not meta:
            return
        try:
            res = await safe_http_call(
                "POST",
                "/nova/servers",
                {
                    "name": meta["vm_name"],
                    "flavor": meta["flavor"],
                    "volume_id": meta["volume_id"],
                    "floating_ip": meta["floating_ip"],
                },
            )
            meta["server_id"] = res.json()["server_id"]
            meta["state"] = "COMPUTE_PROVISIONING"
            for _ in range(5):
                await asyncio.sleep(1)
                chk = await safe_http_call("GET", f"/nova/servers/{meta['server_id']}")
                if chk.json()["status"] == "ACTIVE":
                    meta["state"] = "RUNNING"
                    meta["health"] = "HEALTHY"
                    return
            raise TimeoutError("Nova instance activation timed out.")
        except Exception as e:
            await broker.publish(
                "vm.lifecycle.rollback",
                {
                    "orch_id": orch_id,
                    "reason": str(e),
                    "floating_ip": meta.get("floating_ip"),
                    "volume_id": meta.get("volume_id"),
                    "server_id": meta.get("server_id"),
                },
            )

    @staticmethod
    async def execute_rollback(event: dict):
        orch_id = event.get("orch_id")

        # Evict instantly from Orchestrator inventory to eliminate state flapping on UI
        if orch_id and orch_id in ORCHESTRATOR_DB:
            ORCHESTRATOR_DB.pop(orch_id, None)
            logger.info(
                f"Saga Engine [{orch_id}]: Synchronously evicted from inventory state."
            )

        # Reclaim resources safely using stateless payload variables
        srv_id = event.get("server_id")
        vol_id = event.get("volume_id")
        fl_ip = event.get("floating_ip")

        if srv_id:
            try:
                await safe_http_call("DELETE", f"/nova/servers/{srv_id}")
            except Exception:
                pass
        if vol_id:
            try:
                await safe_http_call("DELETE", f"/cinder/volumes/{vol_id}")
            except Exception:
                pass
        if fl_ip:
            try:
                await safe_http_call("DELETE", f"/neutron/floatingips/{fl_ip}")
            except Exception:
                pass

        logger.info(
            f"Saga Engine [{orch_id or 'Manual'}]: Complete cascading cleanup performed across OpenStack."
        )


async def cluster_heartbeat_monitor():
    while True:
        await asyncio.sleep(2)
        for orch_id, meta in list(ORCHESTRATOR_DB.items()):
            if meta["state"] == "RUNNING":
                try:
                    res = await safe_http_call(
                        "GET", f"/nova/servers/{meta['server_id']}"
                    )
                    if res.json()["status"] == "ERROR":
                        # Permanently transition state to avoid flapping during processing
                        meta["state"] = "FAULTED"
                        meta["health"] = "UNHEALTHY"
                        logger.error(
                            f"Heartbeat Daemon: Permanent hardware failure caught for {orch_id}"
                        )
                        await broker.publish(
                            "vm.lifecycle.rollback",
                            {
                                "orch_id": orch_id,
                                "reason": "Hardware failure detected.",
                                "floating_ip": meta.get("floating_ip"),
                                "volume_id": meta.get("volume_id"),
                                "server_id": meta.get("server_id"),
                            },
                        )
                except Exception:
                    pass


@app.post("/orchestration/deploy", status_code=202)
async def deploy(payload: ProvisionRequest):
    # Bug Fix 2: Proactive Quota Exhaustion Guard
    res = await safe_http_call("GET", "/limits")
    limits = res.json()

    spec = FLAVORS.get(payload.flavor, {"vcpus": 0, "ram": 0})
    if (
        (limits["used_vcpus"] + spec["vcpus"] > limits["max_vcpus"])
        or (limits["used_ram"] + spec["ram"] > limits["max_ram"])
        or (limits["used_storage"] + payload.storage_size_gb > limits["max_storage"])
    ):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=f"Quota Exhausted: Insufficient resources. Requested: {spec['vcpus']} vCPUs, {payload.storage_size_gb}GB Storage.",
        )

    orch_id = f"orch-{random.randint(10000, 99999)}"
    ORCHESTRATOR_DB[orch_id] = {
        "orch_id": orch_id,
        "vm_name": payload.vm_name,
        "flavor": payload.flavor,
        "storage_size_gb": payload.storage_size_gb,
        "state": "PENDING",
        "floating_ip": None,
        "volume_id": None,
        "server_id": None,
        "health": "UNKNOWN",
    }
    await broker.publish("vm.lifecycle.start", {"orch_id": orch_id})
    return {"orchestration_id": orch_id}


@app.get("/orchestration/inventory")
def get_inventory():
    return ORCHESTRATOR_DB


@app.get("/orchestration/limits")
async def get_limits():
    res = await safe_http_call("GET", "/limits")
    return res.json()


@app.delete("/orchestration/terminate/{orch_id}", status_code=202)
async def manual_terminate(orch_id: str):
    # Bug Fix 3: Synchronous database removal for immediate UI synchronization
    meta = ORCHESTRATOR_DB.pop(orch_id, None)
    if not meta:
        raise HTTPException(
            status_code=404, detail="Compute instance node context not found."
        )

    await broker.publish(
        "vm.lifecycle.rollback",
        {
            "orch_id": orch_id,
            "reason": "Operator Intentional Teardown Request",
            "floating_ip": meta.get("floating_ip"),
            "volume_id": meta.get("volume_id"),
            "server_id": meta.get("server_id"),
        },
    )
    return {"status": "Teardown initialized and evicted safely."}


@app.on_event("startup")
async def start_daemons():
    asyncio.create_task(
        broker.consume("vm.lifecycle.start", SagaOrchestrator.start_orchestration)
    )
    asyncio.create_task(
        broker.consume(
            "vm.lifecycle.provision_storage", SagaOrchestrator.allocate_storage
        )
    )
    asyncio.create_task(
        broker.consume(
            "vm.lifecycle.provision_compute", SagaOrchestrator.allocate_compute
        )
    )
    asyncio.create_task(
        broker.consume("vm.lifecycle.rollback", SagaOrchestrator.execute_rollback)
    )
    asyncio.create_task(cluster_heartbeat_monitor())
