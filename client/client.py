import streamlit as st
import requests
import os
import time

st.set_page_config(page_title="Enterprise Cloud Console", layout="wide")
ORCHESTRATOR_API = os.getenv("ORCHESTRATOR_API", "http://localhost:8080/orchestration")

st.title("⚡ Enterprise OpenStack Cloud Dashboard")
st.markdown("---")

# --- SIDEBAR CONTROL: RESOURCE ALLOCATION PANELS ---
st.sidebar.header("Provision Compute Instance Node")
with st.sidebar.form("deployment_form", clear_on_submit=True):
    name = st.text_input("VM Instance ID Name", value="k8s-worker-node")
    flavor_choice = st.selectbox(
        "Select Nova Compute Flavor",
        options=["m1.tiny", "m1.small", "m1.medium", "m1.large"],
        index=1,
        help="tiny (1vCPU/1GB), small (2vCPU/2GB), medium (4vCPU/4GB), large (8vCPU/8GB)",
    )
    storage_size = st.number_input(
        "Cinder Storage Volume Size (GB)", min_value=10, max_value=100, value=20, step=5
    )
    submit_btn = st.form_submit_button("Launch Instance Target")

    if submit_btn and name:
        try:
            payload = {
                "vm_name": name,
                "flavor": flavor_choice,
                "storage_size_gb": storage_size,
            }
            res = requests.post(f"{ORCHESTRATOR_API}/deploy", json=payload)
            if res.status_code == 202:
                st.sidebar.success(f"Saga Queued: {res.json()['orchestration_id']}")
            elif res.status_code == 403:
                st.sidebar.error(f"❌ {res.json()['detail']}")
        except Exception as e:
            st.sidebar.error(f"Orchestrator connection fault: {e}")

# --- METRIC TRACKING BAR: RESOURCE QUOTAS ---
try:
    limits_res = requests.get(f"{ORCHESTRATOR_API}/limits")
    limits = limits_res.json() if limits_res.status_code == 200 else {}
except Exception:
    limits = {}

if limits:
    st.subheader("Available Infrastructure Resource Quotas")
    m1, m2, m3 = st.columns(3)

    left_vcpus = max(0, limits["max_vcpus"] - limits["used_vcpus"])
    left_ram = max(0.0, (limits["max_ram"] - limits["used_ram"]) / 1024)
    left_storage = max(0, limits["max_storage"] - limits["used_storage"])

    m1.metric(
        "Available vCPUs Left",
        f"{left_vcpus} Cores",
        f"Used: {limits['used_vcpus']} / {limits['max_vcpus']}",
    )
    m2.metric(
        "Available RAM Left",
        f"{left_ram:.1f} GB",
        f"Used: {limits['used_ram'] / 1024:.1f} / {limits['max_ram'] / 1024:.1f} GB",
    )
    m3.metric(
        "Available Storage Volume Left",
        f"{left_storage} GB",
        f"Used: {limits['used_storage']} / {limits['max_storage']} GB",
    )
    st.markdown("---")

# --- MAIN INVENTORY MONITOR ---
st.subheader("Active Managed Infrastructure Inventory")
try:
    inv_res = requests.get(f"{ORCHESTRATOR_API}/inventory")
    inventory = inv_res.json() if inv_res.status_code == 200 else {}
except Exception:
    inventory = {}

if not inventory:
    st.info("No active virtual machines cataloged within the orchestration space.")
else:
    for item_id, data in list(inventory.items()):
        with st.expander(
            f"⚙️ {data['vm_name']} ({item_id}) - Profile: {data['flavor'].upper()}",
            expanded=True,
        ):
            col1, col2, col3 = st.columns([3, 5, 2])

            with col1:
                st.markdown(f"**State Machine:** :blue[{data['state']}]")
                st.markdown(
                    f"**Liveness Health:** :green[{data['health']}]"
                    if data["health"] == "HEALTHY"
                    else f"**Liveness Health:** :orange[{data['health']}]"
                )

            with col2:
                st.code(
                    f"IP Network: {data['floating_ip'] or 'Allocating...'}\n"
                    f"Volume ID: {data['volume_id'] or 'Provisioning...'}\n"
                    f"Server ID: {data['server_id'] or 'Scheduling...'}"
                )

            with col3:
                if st.button("Manual Decommission", key=f"del-{item_id}"):
                    del_res = requests.delete(f"{ORCHESTRATOR_API}/terminate/{item_id}")
                    if del_res.status_code == 202:
                        st.toast("Decommissioning completed instantly.")
                        time.sleep(0.5)
                        st.rerun()

# --- LIVE AUTO REFRESH LOOP ---
time.sleep(2)
st.rerun()
