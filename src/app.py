"""S3 Cleaner – Streamlit UI."""
import atexit
import os
import select
import signal
import sqlite3
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import streamlit as st
import pandas as pd

PROJECT_ROOT = Path(__file__).parent.parent
DB_DIR = PROJECT_ROOT / ".local"
REGISTRY_PATH = DB_DIR / "scans.db"

# Track scan subprocess for cleanup on exit
_scan_proc = None

def _cleanup_scan():
    if _scan_proc and _scan_proc.poll() is None:
        _scan_proc.terminate()
        try:
            _scan_proc.wait(timeout=30)
        except subprocess.TimeoutExpired:
            _scan_proc.kill()
            _scan_proc.wait()

atexit.register(_cleanup_scan)
import threading
if threading.current_thread() is threading.main_thread():
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

st.set_page_config(page_title="S3 Cleaner", layout="wide")
st.title("🪣 S3 Cleaner Dashboard")


def format_bytes(b):
    if b is None:
        return "—"
    for unit in ["B", "KB", "MB", "GB"]:
        if abs(b) < 1024:
            return f"{b:.1f} {unit}"
        b /= 1024
    return f"{b:.1f} TB"


def get_registry() -> sqlite3.Connection | None:
    if not REGISTRY_PATH.exists():
        return None
    return sqlite3.connect(str(REGISTRY_PATH), check_same_thread=False)


def get_scan_db(scan_id: int) -> sqlite3.Connection | None:
    path = DB_DIR / f"scan_{scan_id:03d}.db"
    if not path.exists():
        return None
    return sqlite3.connect(str(path), check_same_thread=False)


registry = get_registry()

if registry is None:
    st.warning(f"No registry found at `{REGISTRY_PATH}`. Run a scan first.")
    st.stop()

# --- Sidebar: Scan controls ---
st.sidebar.header("🔄 Scan")

running = pd.read_sql("SELECT * FROM scans WHERE status = 'running' ORDER BY id DESC LIMIT 1", registry)

scan_triggered = False

def _pid_alive(pid):
    """Check if a process is still running."""
    if pid is None:
        return False
    try:
        os.kill(int(pid), 0)
        return True
    except (OSError, TypeError):
        return False

if not running.empty:
    scan_row = running.iloc[0]
    pid = scan_row.get("pid")
    alive = _pid_alive(pid)
    started = scan_row["started_at"]

    # Elapsed time
    try:
        start_dt = datetime.fromisoformat(started)
        elapsed = datetime.now(start_dt.tzinfo) - start_dt
        elapsed_str = str(elapsed).split(".")[0]  # HH:MM:SS
    except Exception:
        elapsed_str = "?"

    if alive:
        st.sidebar.warning(f"⏳ Scan #{int(scan_row['id'])} running")
        st.sidebar.caption(f"PID `{pid}` · elapsed {elapsed_str}")
    else:
        st.sidebar.error(f"⚠️ Scan #{int(scan_row['id'])} stale (process dead)")
        st.sidebar.caption(f"Started {started}")

    col1, col2 = st.sidebar.columns(2)
    if alive and col1.button("▶️ Resume"):
        scan_triggered = "resume"
    if not alive and col1.button("▶️ Resume"):
        scan_triggered = "resume"
    if col2.button("🛑 Stop" if alive else "❌ Cancel"):
        if alive and pid:
            os.kill(int(pid), signal.SIGTERM)
        registry.execute("UPDATE scans SET status = 'cancelled', finished_at = datetime('now') WHERE status = 'running'")
        registry.commit()
        st.rerun()
else:
    if st.sidebar.button("▶️ Run New Scan", type="primary"):
        scan_triggered = "new"

if scan_triggered:
    cmd = [sys.executable, "-u", "src/s3_analyzer.py", "duplicates", "--db", str(DB_DIR)]
    if scan_triggered == "resume":
        cmd.append("--resume")
    with st.status("🔍 Scanning S3..." if scan_triggered == "new" else "🔍 Resuming scan...", expanded=True):
        log_area = st.empty()
        proc = subprocess.Popen(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1, cwd=str(PROJECT_ROOT),
        )
        _scan_proc = proc
        registry.execute("UPDATE scans SET pid = ? WHERE status = 'running'", (proc.pid,))
        registry.commit()
        output_lines = []
        try:
            while proc.poll() is None:
                ready, _, _ = select.select([proc.stdout], [], [], 1.0)
                if ready:
                    line = proc.stdout.readline()
                    if line:
                        output_lines.append(line.strip())
                        log_area.code("\n".join(output_lines[-15:]), language=None)
            # drain remaining output
            for line in proc.stdout:
                if line.strip():
                    output_lines.append(line.strip())
            log_area.code("\n".join(output_lines[-15:]), language=None)
        except (KeyboardInterrupt, SystemExit):
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
    if proc.returncode == 0:
        st.success("✅ Scan complete!")
    else:
        st.error(f"Scan failed (exit {proc.returncode})")
    st.rerun()

# --- Sidebar: Snapshot selector ---
st.sidebar.header("📸 Snapshots")
scans_df = pd.read_sql("SELECT * FROM scans ORDER BY started_at DESC", registry)

scan_conn = None
if scans_df.empty:
    st.sidebar.info("No scans recorded yet.")
    st.stop()

options = [
    f"#{int(row.id)} — {row.started_at} ({row.status})"
    for row in scans_df.itertuples()
]
choice = st.sidebar.selectbox("Select scan", options)
selected_scan_id = int(choice.split("#")[1].split(" ")[0])
scan_conn = get_scan_db(selected_scan_id)

if scan_conn is None:
    st.warning(f"Scan DB for #{selected_scan_id} not found.")
    st.stop()

# --- Sidebar: Navigation ---
st.sidebar.header("Navigation")
page = st.sidebar.radio("View", ["Overview", "Duplicate Groups", "Deletions"])

# --- Overview ---
if page == "Overview":
    st.header("📊 Overview")

    total_groups = pd.read_sql("SELECT COUNT(*) as c FROM groups", scan_conn)["c"].iloc[0]
    total_objects = pd.read_sql("SELECT COUNT(*) as c FROM objects", scan_conn)["c"].iloc[0]
    deletable = total_objects - total_groups

    size_df = pd.read_sql("SELECT size FROM objects WHERE size IS NOT NULL", scan_conn)
    has_sizes = not size_df.empty

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Duplicate Groups", total_groups)
    c2.metric("Total Objects", total_objects)
    c3.metric("🗑️ Deletable", deletable)

    wasted = 0
    if has_sizes:
        wasted_df = pd.read_sql("""
            SELECT SUM(total) - SUM(min_size) as wasted FROM (
                SELECT SUM(o.size) as total, MIN(o.size) as min_size
                FROM objects o
                JOIN groups g ON o.group_id = g.id
                WHERE o.size IS NOT NULL
                GROUP BY g.id
            )
        """, scan_conn)
        wasted = wasted_df["wasted"].iloc[0] or 0
        c4.metric("💾 Wasted Space", format_bytes(wasted))
    else:
        c4.metric("💾 Wasted Space", "No size data")

    st.info(f"Keeping 1 file per group → **{deletable}** files ({format_bytes(wasted) if has_sizes else '?'}) can be removed.")

    # Largest groups
    st.subheader("🏔️ Largest Duplicate Groups")
    largest = pd.read_sql("""
        SELECT g.group_index as "Group", COUNT(*) as "Copies", SUM(o.size) as "Total Size"
        FROM groups g JOIN objects o ON o.group_id = g.id
        GROUP BY g.id ORDER BY SUM(o.size) DESC NULLS LAST LIMIT 20
    """, scan_conn)
    if has_sizes:
        largest["Total Size"] = largest["Total Size"].apply(format_bytes)
    st.dataframe(largest, use_container_width=True)

    # Distribution
    st.subheader("📈 Group Size Distribution")
    dist = pd.read_sql("SELECT COUNT(*) as copies FROM objects o JOIN groups g ON o.group_id=g.id GROUP BY g.id", scan_conn)
    if not dist.empty:
        dist = dist["copies"].value_counts().sort_index().reset_index()
        dist.columns = ["Copies per Group", "Number of Groups"]
        st.bar_chart(dist, x="Copies per Group", y="Number of Groups")

    # Cleanup controls
    if deletable > 0:
        st.subheader("🧹 Cleanup")
        st.warning(f"This will delete **{deletable}** duplicate files ({format_bytes(wasted) if has_sizes else '?'}).")
        st.info("S3 versioning is enabled — all deletions are reversible.")
        col_dry, col_del = st.columns(2)
        dry_run = col_dry.button("🔍 Dry Run")
        delete = col_del.button("🗑️ Delete Duplicates", type="primary")

        if dry_run or delete:
            # Get bucket name from selected scan
            bucket_name = pd.read_sql("SELECT name FROM buckets LIMIT 1", scan_conn)["name"].iloc[0]
            cmd = [sys.executable, "-u", "src/s3_analyzer.py", "cleanup",
                   "--db", str(DB_DIR), "--bucket", bucket_name, "--yes"]
            if dry_run:
                cmd.append("--dry-run")
            with st.status("🧹 Running cleanup..." if delete else "🔍 Dry run...", expanded=True):
                log_area = st.empty()
                proc = subprocess.Popen(
                    cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, bufsize=1, cwd=str(PROJECT_ROOT),
                )
                lines = []
                try:
                    while proc.poll() is None:
                        ready, _, _ = select.select([proc.stdout], [], [], 1.0)
                        if ready:
                            line = proc.stdout.readline()
                            if line:
                                lines.append(line.strip())
                                log_area.code("\n".join(lines[-20:]), language=None)
                    for line in proc.stdout:
                        if line.strip():
                            lines.append(line.strip())
                    log_area.code("\n".join(lines[-20:]), language=None)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait()
            if proc.returncode == 0:
                st.success("✅ Done!" if delete else "✅ Dry run complete.")
            else:
                st.error(f"Failed (exit {proc.returncode})")
            if delete:
                st.rerun()

# --- Duplicate Groups ---
elif page == "Duplicate Groups":
    st.header("🔍 Duplicate Groups")
    df = pd.read_sql("""
        SELECT g.group_index, b.name as bucket, o.key, o.size
        FROM objects o
        JOIN groups g ON o.group_id = g.id
        JOIN buckets b ON g.bucket_id = b.id
        ORDER BY g.group_index, o.key
    """, scan_conn)
    if df.empty:
        st.info("No duplicates found.")
    else:
        group_ids = sorted(df["group_index"].unique())
        selected = st.selectbox("Group", group_ids, format_func=lambda x: f"Group {x}")
        group_df = df[df["group_index"] == selected][["bucket", "key", "size"]].copy()
        if group_df["size"].notna().any():
            group_df["size"] = group_df["size"].apply(format_bytes)
        st.dataframe(group_df, use_container_width=True)
        st.caption(f"{len(group_ids)} groups total · {len(group_df)} files in this group")

# --- Deletions ---
elif page == "Deletions":
    st.header("🗑️ Deletion Log")
    df = pd.read_sql("""
        SELECT key, bucket, deleted_at FROM deletions ORDER BY deleted_at DESC
    """, registry)
    if df.empty:
        st.info("No deletions recorded.")
    else:
        st.metric("Total Deleted", len(df))
        st.dataframe(df, use_container_width=True)
