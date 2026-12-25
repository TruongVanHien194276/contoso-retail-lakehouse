"""Theo dõi chính sách hiện hành, sự kiện CDC và snapshot Iceberg"""

import json
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

from dashboard.data import snapshot


ROOT = Path(__file__).resolve().parents[1]


@st.cache_data(max_entries=2)
def load_tables(run_id, paths):
    with duckdb.connect() as db:
        db.execute("SET threads=2")
        db.execute("SET memory_limit='256MB'")

        return {
            name: db.execute("SELECT * FROM read_parquet(?)", [path]).df()
            for name, path in paths.items()
        }


def show_cdc():
    st.subheader("Vận hành CDC và chính sách giao hàng")

    try:
        manifest, paths = snapshot("ops")
    except FileNotFoundError:
        st.info("Chưa có bản xuất CDC, hoàn thành luồng chính sách trước")
        return

    tables = load_tables(manifest["run_id"], paths)
    current = tables["current_policy"]
    events = tables["policy_events"].copy()
    snapshots = tables["policy_snapshots"]
    active = current.loc[~current["is_deleted"]].copy()

    st.caption(
        "Chính sách vận hành mô phỏng hiện hành, độc lập KPI bán hàng 2024 "
        f"· Bản xuất UTC {manifest['generated_at']}"
    )

    columns = st.columns(4)
    columns[0].metric("Chính sách hiệu lực", len(active))
    columns[1].metric("Dòng đánh dấu đã xóa", int(current["is_deleted"].sum()))
    columns[2].metric("Sự kiện r/c/u/d", len(events))
    columns[3].metric("Snapshot Iceberg", len(snapshots))

    active["Cửa hàng"] = active["store_id"].astype(str)
    st.plotly_chart(
        px.bar(
            active,
            x="Cửa hàng",
            y="sla_days",
            color="Cửa hàng",
            title="Ngưỡng giao hàng đang áp dụng trong bảng nguồn",
            labels={"sla_days": "Số ngày"},
        ),
        width="stretch",
    )

    st.dataframe(
        current[["store_id", "sla_days", "sla_note", "is_deleted"]].rename(
            columns={
                "store_id": "Cửa hàng",
                "sla_days": "Ngưỡng ngày",
                "sla_note": "Ghi chú",
                "is_deleted": "Đã xóa",
            }
        ),
        hide_index=True,
    )

    counts = events.groupby("event_op").size().reset_index(name="Số sự kiện")
    counts["Thao tác"] = counts["event_op"].map(
        {"r": "Snapshot", "c": "Thêm", "u": "Sửa", "d": "Xóa"}
    )
    st.plotly_chart(
        px.bar(
            counts,
            x="Thao tác",
            y="Số sự kiện",
            title="Các thay đổi đã đi qua Kafka",
        ),
        width="stretch",
    )

    events["Cửa hàng"] = events["store_id"].astype(str)
    st.plotly_chart(
        px.scatter(
            events,
            x="kafka_ts",
            y="sla_days",
            color="Cửa hàng",
            symbol="event_op",
            hover_data=["kafka_offset", "source_lsn"],
            title="Lịch sử sự kiện và giá trị SLA",
            labels={
                "kafka_ts": "Thời điểm Kafka UTC",
                "sla_days": "Số ngày",
                "event_op": "Loại CDC",
            },
        ),
        width="stretch",
    )

    st.dataframe(
        snapshots.sort_values("committed_at", ascending=False), hide_index=True
    )

    proof = ROOT / "artifacts/evidence/cdc_validation.json"

    if proof.exists():
        result = json.loads(proof.read_text())
        st.markdown("**Biên bản kiểm thử đã lưu**")
        st.write(
            {
                "PostgreSQL khớp Iceberg": result["iceberg_matches_source"],
                "Áp dụng lại không đổi": result["reapply_unchanged"],
                "Snapshot dùng time travel": str(result["before_snapshot"]),
                "SLA cũ cửa hàng 10": result["time_travel"]["store_10_sla"],
                "Cột đã thêm": sorted(
                    set(result["schema_after"]) - set(result["schema_before"])
                ),
            }
        )

    st.caption(
        "r có thể xuất hiện nhiều lần khi chạy lại snapshot "
        "· Tombstone Kafka giữ trong Bronze, xóa nghiệp vụ giữ is_deleted"
    )
    st.download_button(
        "Tải chính sách CSV",
        current.to_csv(index=False).encode("utf-8-sig"),
        file_name="chinh_sach_giao_hang.csv",
        mime="text/csv",
    )
