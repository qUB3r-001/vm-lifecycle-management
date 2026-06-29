# OpenStack Orchestrator: System Architecture & Architectural Decisions

## 1. Structural Architecture Writeup
This platform acts as an explicit event-driven Saga manager overseeing independent, virtual infrastructure modules representing OpenStack core primitives (Nova, Neutron, and Cinder).

### Bug Resolution Architecture Details

#### Bug 1 Resolved: Machine Flapping & State Flapping Prevention
Previously, when the chaos hardware daemon marked a compute server as failed, the monitoring pipeline experienced an asynchronous race condition. The loop repeatedly polled Nova during rollback execution, causing the instance state to flap between `ACTIVE` and `ERROR` on the UI dashboard. 

This has been fixed by introducing a single-state boundary lock inside the monitoring loop. The moment an infrastructure exception is caught, the Orchestrator updates the state to `FAULTED`, isolates the resource, and dispatches a stateless rollback message. This prevents duplicate monitoring flags and ensures smooth state transitions.

#### Bug 2 Resolved: Proactive Quota Capacity Guard
To resolve the issue where exhausted allocations left provisioning requests stuck in a perpetual `PENDING` state, a validation hook was added to the entry endpoint (`/orchestration/deploy`). 

The Orchestrator now queries backend capacities synchronously *before* accepting a deployment request. If resource thresholds are exceeded, the control plane returns an immediate `HTTP 403 Forbidden` response containing resource usage details, keeping the queue free of un-schedulable jobs.

#### Bug 3 Resolved: Immediate State Decommissioning
To fix the issue where terminated nodes remained visible on the dashboard until a manual page reload, the deletion path was refactored around stateless event payloads. 

When a user triggers a decommission request, the Orchestrator synchronously evicts the instance key from the memory cache (`ORCHESTRATOR_DB`) before returning an HTTP success code. The underlying resource tracking handles the cleanup asynchronously in the background using standalone network and storage identifiers passed directly inside the event message payload:

```text
[Delete Target Click] ──> Pop orch_id from ORCHESTRATOR_DB (Synchronous UI Update)
                             │
                             └──> Enqueue Stateless Payload Message 
                                     └──> Async Cascade Deallocations (Nova/Cinder/Neutron)
