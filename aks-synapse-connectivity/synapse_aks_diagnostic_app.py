"""Streamlit diagnostic: pod IP, Synapse DNS and TCP 1433 from AKS.

Run this inside the AKS pod, not on a laptop. A laptop result proves only
the laptop network path and identity.

Environment variables:

    SYNAPSE_SERVER=<workspace>.sql.azuresynapse.net
    ALLOWED_SOURCE_PREFIXES=<cidr>,<cidr>   # optional, from NSG rule

The pod IP check is indicative only: overlay networking or SNAT can make
the effective source seen by the NSG differ from the pod IP.
"""

import ipaddress
import os
import socket

import streamlit as st

SERVER = os.environ["SYNAPSE_SERVER"]
PORT = int(os.environ.get("SYNAPSE_PORT", "1433"))
ALLOWED = [
    p.strip()
    for p in os.environ.get("ALLOWED_SOURCE_PREFIXES", "").split(",")
    if p.strip()
]

st.set_page_config(page_title="Synapse AKS Diagnostic", layout="wide")
st.title("Synapse AKS Diagnostic")
st.caption(f"Server: {SERVER}:{PORT}")

if st.button("Refresh"):
    st.rerun()

# 1. Pod IP
try:
    pod_ip = socket.gethostbyname(socket.gethostname())
    st.write("Pod IP:", pod_ip)
except Exception as e:
    pod_ip = None
    st.error(f"Pod IP lookup failed: {e}")

# 2. Is pod IP inside an allowed NSG source prefix?
if pod_ip and ALLOWED:
    matches = [
        prefix
        for prefix in ALLOWED
        if ipaddress.ip_address(pod_ip) in ipaddress.ip_network(prefix)
    ]
    if matches:
        st.success(f"Pod IP matches allowed source prefix: {matches}")
    else:
        st.error(
            f"Pod IP {pod_ip} is NOT in allowed source prefixes {ALLOWED}. "
            "NSG rule will not match this pod."
        )

# 3. DNS resolution (must match customer Sql private endpoint IP)
try:
    resolved = socket.gethostbyname(SERVER)
    st.write("Synapse DNS resolved IP:", resolved)
except Exception as e:
    st.error(f"DNS failed: {e}")
    st.stop()

# 4. Raw TCP connection to SQL port
try:
    with socket.create_connection((SERVER, PORT), timeout=10):
        st.success(f"TCP {PORT} from AKS: SUCCESS")
except Exception as e:
    st.error(f"TCP {PORT} from AKS: FAILED - {type(e).__name__}: {e}")
