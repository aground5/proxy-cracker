import streamlit as st
import time
import pandas as pd
from core_scanner import ScannerCore
from datetime import timedelta

st.set_page_config(
    page_title="Gofile Discovery Dashboard",
    page_icon="🕵️",
    layout="wide",
)

# Custom CSS
st.markdown("""
<style>
    .metric-card {
        background-color: #1e1e1e;
        padding: 15px;
        border-radius: 10px;
        border: 1px solid #333;
    }
    .stDataFrame { width: 100%; }
</style>
""", unsafe_allow_html=True)

# Singleton Scanner Instance
@st.cache_resource
def get_scanner():
    return ScannerCore(max_workers=800)

scanner = get_scanner()

# Sidebar Controls
with st.sidebar:
    st.title("Controls")
    
    if st.button("Start Scanner", type="primary"):
        if not scanner.stop_event.is_set() and hasattr(scanner, 'executor'):
            st.warning("Scanner is already running!")
        else:
            scanner.start()
            st.success("Scanner started!")
            
    if st.button("Stop Scanner", type="secondary"):
        scanner.stop()
        st.error("Scanner stopped!")

    st.markdown("---")
    st.caption("Settings")
    # In a real app we might want to allow changing max_workers here,
    # but that requires restarting the scanner instance.

# Main Dashboard
st.title("🕵️ Gofile Discovery Dashboard")

# Fetch Stats
stats = scanner.get_aggregated_stats()
proxy_stats = scanner.pm.get_stats_df()

# 1. Top Metrics Row
col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric("Total Scanned (DB)", f"{stats['total_scanned']:,}")
with col2:
    st.metric("Total Found (DB)", f"{stats['total_found']:,}")
with col3:
    st.metric("Session Speed", f"{stats['rps']:.2f} req/s")
with col4:
    hit_rate = (stats['total_found'] / stats['total_scanned'] * 100) if stats['total_scanned'] > 0 else 0
    st.metric("Hit Probability", f"{hit_rate:.6f}%")

# 2. Estimation & Rate Limit Status
col_warn, col_est = st.columns([1, 2])

with col_warn:
    backoff = stats['backoff']
    if backoff > 0:
        st.error(f"⚠️ RATE LIMITED! Global Pause: {backoff:.1f}s remaining")
    else:
        st.success("✅ System Status: Healthy")

with col_est:
    # Estimate time
    total_combinations = 62**6
    remaining = total_combinations - stats['total_scanned']
    if stats['rps'] > 0:
        eta_seconds = remaining / stats['rps']
        eta_str = str(timedelta(seconds=int(eta_seconds)))
    else:
        eta_str = "Calculating..."
    
    st.info(f"Estimated Completion: {eta_str}")

# 3. Tabs for Details
tab1, tab2 = st.tabs(["Worker Status", "Proxy Statistics"])

with tab1:
    if stats['workers']:
        worker_data = [
            {"Worker": f"#{k+1}", "State": v["status"], "Current ID": v["id"], "Proxy": v["proxy"]}
            for k, v in stats['workers'].items()
        ]
        st.dataframe(pd.DataFrame(worker_data), width="stretch", hide_index=True)
    else:
        st.write("No workers initialized.")

with tab2:
    if proxy_stats:
        df_proxies = pd.DataFrame(proxy_stats)
        # Sort by usage
        df_proxies = df_proxies.sort_values(by="Requests", ascending=False)
        st.dataframe(df_proxies, width="stretch", hide_index=True)
    else:
        st.info("No proxy statistics available yet.")

# Auto-refresh at the end
if scanner.is_running:
    time.sleep(1)
    st.rerun()
