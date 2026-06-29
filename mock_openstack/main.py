import asyncio
import random
import logging
from typing import Dict, Any
from fastapi import FastAPI, HTTPException, status, BackgroundTasks
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("MockOpenStack")

app = FastAPI(title="Capacity-Aware Mock OpenStack", version="4.0")

# --- COMPUTE FLAVORS ---
FLAVORS = {
    "m1.tiny": {"vcpus": 1, "ram": 1024},
    "m1.small": {"vcpus": 2, "ram": 2048},
    "m1.medium": {"vcpus": 4, "ram": 4096},
    "m1.large": {"vcpus": 8, "ram": 8192},
}

# --- TRACKED CLUSTER POOLS ---
IN_MEMORY_QUOTAS = {"vcpus": 10, "ram": 20480, "storage": 200}
IN_MEMORY_USAGE = {"vcpus": 0, "ram": 0, "storage": 0}

REGISTRY_NEUTRON: Dict[str, Dict[str, Any]] = {}
REGISTRY_CINDER: Dict[str, Dict[str, Any]] = {}
REGISTRY_NOVA: Dict[str, Dict[str, Any]] = {}

FLAKINESS_RATE = 0.00
HARDWARE_CRASH_RATE = 0.00


def enforce_chaos_policy():
    if random.random() < FLAKINESS_RATE:
        logger.warning("Chaos Engine: Transient 500 API exception injected.")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Transient Infrastructure Interruption",
        )


@app.on_event("startup")
async def start_chaos_daemon():
    asyncio.create_task(hardware_failure_daemon())


async def hardware_failure_daemon():
    while True:
        await asyncio.sleep(10)
        for server_id, server in list(REGISTRY_NOVA.items()):
            if server["status"] == "ACTIVE" and random.random() < HARDWARE_CRASH_RATE:
                logger.error(
                    f"Chaos Daemon: Hard crashed hardware node for compute instance {server_id}!"
                )
                server["status"] = "ERROR"


@app.get("/limits")
def get_limits():
    return {
        "max_vcpus": IN_MEMORY_QUOTAS["vcpus"],
        "used_vcpus": IN_MEMORY_USAGE["vcpus"],
        "max_ram": IN_MEMORY_QUOTAS["ram"],
        "used_ram": IN_MEMORY_USAGE["ram"],
        "max_storage": IN_MEMORY_QUOTAS["storage"],
        "used_storage": IN_MEMORY_USAGE["storage"],
    }


# --- NEUTRON ---
class IPAllocation(BaseModel):
    vm_name: str


@app.post("/neutron/floatingips")
def allocate_ip(payload: IPAllocation):
    enforce_chaos_policy()
    ip = f"10.180.4.{random.randint(20, 250)}"
    REGISTRY_NEUTRON[ip] = {"vm_name": payload.vm_name}
    logger.info(f"Neutron: Synchronously allocated IP {ip}")
    return {"floating_ip": ip}


@app.delete("/neutron/floatingips/{floating_ip}", status_code=204)
def deallocate_ip(floating_ip: str):
    if floating_ip in REGISTRY_NEUTRON:
        REGISTRY_NEUTRON.pop(floating_ip, None)
        logger.info(f"Neutron: Released IP {floating_ip}")


# --- CINDER ---
class VolumeCreation(BaseModel):
    size_gb: int


@app.post("/cinder/volumes", status_code=202)
def create_volume(payload: VolumeCreation, background_tasks: BackgroundTasks):
    enforce_chaos_policy()
    if IN_MEMORY_USAGE["storage"] + payload.size_gb > IN_MEMORY_QUOTAS["storage"]:
        raise HTTPException(
            status_code=403, detail="Cinder Storage capacity limit hit."
        )

    vol_id = f"vol-{random.randint(1000, 9999)}"
    IN_MEMORY_USAGE["storage"] += payload.size_gb
    REGISTRY_CINDER[vol_id] = {"size": payload.size_gb, "status": "CREATING"}

    async def worker():
        await asyncio.sleep(5)
        if vol_id in REGISTRY_CINDER:
            REGISTRY_CINDER[vol_id]["status"] = "AVAILABLE"

    background_tasks.add_task(worker)
    return {"volume_id": vol_id, "status": "CREATING"}


@app.get("/cinder/volumes/{volume_id}")
def get_volume(volume_id: str):
    if volume_id not in REGISTRY_CINDER:
        raise HTTPException(404)
    return REGISTRY_CINDER[volume_id]


@app.delete("/cinder/volumes/{volume_id}", status_code=204)
def delete_volume(volume_id: str):
    if volume_id in REGISTRY_CINDER:
        vol = REGISTRY_CINDER.pop(volume_id)
        IN_MEMORY_USAGE["storage"] -= vol["size"]
        logger.info(f"Cinder: Released Storage Volume {volume_id}")


# --- NOVA ---
class ServerCreation(BaseModel):
    name: str
    flavor: str
    volume_id: str
    floating_ip: str


@app.post("/nova/servers", status_code=202)
def create_instance(payload: ServerCreation, background_tasks: BackgroundTasks):
    enforce_chaos_policy()
    if payload.flavor not in FLAVORS:
        raise HTTPException(status_code=400, detail="Unknown flavor profile.")

    spec = FLAVORS[payload.flavor]
    if (IN_MEMORY_USAGE["vcpus"] + spec["vcpus"] > IN_MEMORY_QUOTAS["vcpus"]) or (
        IN_MEMORY_USAGE["ram"] + spec["ram"] > IN_MEMORY_QUOTAS["ram"]
    ):
        raise HTTPException(
            status_code=403, detail="Nova compute allocations exceeded limits."
        )

    srv_id = f"inst-{random.randint(5000, 9999)}"
    IN_MEMORY_USAGE["vcpus"] += spec["vcpus"]
    IN_MEMORY_USAGE["ram"] += spec["ram"]

    REGISTRY_NOVA[srv_id] = {
        "name": payload.name,
        "flavor": payload.flavor,
        "status": "BUILD",
        "volume_id": payload.volume_id,
        "floating_ip": payload.floating_ip,
    }

    async def worker():
        await asyncio.sleep(5)
        if srv_id in REGISTRY_NOVA:
            REGISTRY_NOVA[srv_id]["status"] = "ACTIVE"

    background_tasks.add_task(worker)
    return {"server_id": srv_id, "status": "BUILD"}


@app.get("/nova/servers/{server_id}")
def get_instance(server_id: str):
    if server_id not in REGISTRY_NOVA:
        raise HTTPException(404)
    return REGISTRY_NOVA[server_id]


@app.delete("/nova/servers/{server_id}", status_code=204)
def terminate_instance(server_id: str):
    if server_id in REGISTRY_NOVA:
        srv = REGISTRY_NOVA.pop(server_id)
        spec = FLAVORS[srv["flavor"]]
        IN_MEMORY_USAGE["vcpus"] -= spec["vcpus"]
        IN_MEMORY_USAGE["ram"] -= spec["ram"]
        logger.info(f"Nova: Reclaimed Compute Instance {server_id}")
