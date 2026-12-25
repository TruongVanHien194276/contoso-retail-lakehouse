"""Bảng điều khiển doanh thu, biên lãi, giao hàng và chất lượng"""

import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard.data import filter_fact, indicators, read_fact, snapshot
from dashboard.forecast_view import show_forecasts
from dashboard.operations import show_cdc
from dashboard.views import (
    show_customers,
    show_delivery_service,
    show_discounts,
    show_geography,
    show_products,
    show_trends,
)


st.set_page_config(
    page_title="Contoso Retail Lakehouse",
    page_icon="📊",
    layout="wide",
)

st.title("Contoso Retail Lakehouse")
st.caption("Dữ liệu bán lẻ mô phỏng · Nguồn SQLBI · Tiền cơ sở USD")


@st.cache_data(max_entries=3)
def load_fact(path):
    return read_fact(path)


try:
    manifest, paths = snapshot()
except FileNotFoundError:
    st.info("Chưa có bản xuất Gold, chạy batch.py --step all trước")

    st.stop()

fact = load_fact(paths["fact_sales_line"])
fact["business_date"] = pd.to_datetime(fact["business_date"])

minimum = fact["business_date"].min().date()
maximum = fact["business_date"].max().date()

with st.sidebar:
    st.header("Phân tích")

    page = st.selectbox(
        "Nội dung",
        [
            "Bán hàng",
            "Xu hướng",
            "Sản phẩm",
            "Khách hàng",
            "Thị trường",
            "Chiết khấu",
            "Biên lãi",
            "Giao hàng",
            "Chất lượng dữ liệu",
            "Vận hành CDC",
            "Dự báo & mô hình",
        ],
        key="page",
    )

    if page not in ["Vận hành CDC", "Dự báo & mô hình"]:
        st.subheader("Bộ lọc")

        period = st.date_input(
            "Ngày đặt hàng",
            value=(minimum, maximum),
            min_value=minimum,
            max_value=maximum,
        )
        channels = st.multiselect(
            "Kênh bán",
            sorted(fact["channel"].unique()),
            default=sorted(fact["channel"].unique()),
        )

        st.caption(f"Cập nhật UTC: {manifest['generated_at']}")
        st.caption(f"Phiên bản: {manifest['run_id'][:12]}")
    else:
        st.caption("Trang này dùng snapshot riêng, không áp bộ lọc bán hàng")

if page == "Vận hành CDC":
    show_cdc()
    st.stop()

if page == "Dự báo & mô hình":
    show_forecasts()
    st.stop()

if len(period) != 2:
    st.info("Chọn đủ ngày bắt đầu và ngày kết thúc")

    st.stop()

selected = filter_fact(fact, period[0], period[1], channels)
if selected.empty:
    st.info("Bộ lọc chưa có dữ liệu")

    st.stop()

kpi = indicators(selected)
columns = st.columns(4)
columns[0].metric(
    "Doanh thu USD",
    f"${kpi['revenue_usd'] / 1_000_000:.2f}M",
    help=f"Giá trị đầy đủ: ${kpi['revenue_usd']:,.2f}",
)
columns[1].metric(
    "Lãi gộp USD",
    f"${kpi['gross_profit_usd'] / 1_000_000:.2f}M",
    help=f"Giá trị đầy đủ: ${kpi['gross_profit_usd']:,.2f}",
)
columns[2].metric(
    "Biên lãi gộp",
    f"{kpi['margin']:.1%}" if kpi["margin"] is not None else "N/A",
)
columns[3].metric("Số dòng hàng", f"{kpi['rows']:,}")
st.caption("M = triệu USD · Di chuột vào dấu hỏi để xem số tiền đầy đủ")

if page == "Bán hàng":
    daily = selected.groupby(["business_date", "channel"], as_index=False)[
        "revenue_usd"
    ].sum()

    st.plotly_chart(
        px.line(
            daily,
            x="business_date",
            y="revenue_usd",
            color="channel",
            title="Doanh thu theo ngày và kênh",
            labels={
                "business_date": "Ngày đặt",
                "revenue_usd": "Doanh thu USD",
                "channel": "Kênh",
            },
        ),
        width="stretch",
    )

    stores = (
        selected.groupby("store_name", as_index=False)["revenue_usd"]
        .sum()
        .nlargest(10, "revenue_usd")
    )

    st.plotly_chart(
        px.bar(
            stores,
            x="revenue_usd",
            y="store_name",
            orientation="h",
            title="10 cửa hàng có doanh thu cao nhất",
            labels={"revenue_usd": "Doanh thu USD", "store_name": "Cửa hàng"},
        ),
        width="stretch",
    )

    channel = selected.groupby("channel")["revenue_usd"].sum()

    leader = channel.idxmax()

    share = channel.max() / channel.sum()

    st.markdown(
        f"**{leader} đóng góp {share:.1%} doanh thu trong kỳ lọc** "
        "· Theo dõi riêng kênh này khi lập kế hoạch bán"
    )

elif page == "Xu hướng":
    show_trends(selected, period[0], period[1])

elif page == "Sản phẩm":
    show_products(selected)

elif page == "Khách hàng":
    show_customers(selected, period[1])

elif page == "Thị trường":
    show_geography(selected)

elif page == "Chiết khấu":
    show_discounts(selected)

elif page == "Biên lãi":
    groups = selected.groupby("category", as_index=False)[
        ["revenue_usd", "gross_profit_usd", "quantity"]
    ].sum()

    groups["margin"] = groups["gross_profit_usd"] / groups["revenue_usd"]

    st.plotly_chart(
        px.scatter(
            groups,
            x="revenue_usd",
            y="margin",
            size="quantity",
            color="category",
            hover_name="category",
            title="Doanh thu, biên lãi và số lượng theo nhóm hàng",
            labels={
                "revenue_usd": "Doanh thu USD",
                "margin": "Biên lãi",
                "category": "Nhóm hàng",
                "quantity": "Số lượng",
            },
        ),
        width="stretch",
    )

    st.dataframe(groups, hide_index=True)

    lowest = groups.loc[groups["margin"].idxmin()]

    st.markdown(
        f"**{lowest['category']} có biên lãi thấp nhất, "
        f"{lowest['margin']:.1%}** · Kiểm giá vốn và mức giảm giá "
        "trước khi ưu tiên tăng doanh số"
    )

elif page == "Giao hàng":
    # Tính phân vị từ dòng hàng, không cộng trung bình P90 của từng ngày
    delivery = (
        selected.groupby("channel")["lead_days"]
        .agg(
            p50="median",
            p90=lambda values: values.quantile(0.9),
            line_count="count",
        )
        .reset_index()
    )

    st.plotly_chart(
        px.bar(
            delivery,
            x="channel",
            y=["p50", "p90"],
            barmode="group",
            title="Thời gian đặt đến giao theo dòng hàng",
            labels={
                "channel": "Kênh",
                "value": "Số ngày",
                "variable": "Phân vị",
            },
        ),
        width="stretch",
    )

    st.plotly_chart(
        px.histogram(
            selected,
            x="lead_days",
            color="channel",
            barmode="group",
            title="Phân bố số ngày giao hàng",
            labels={"lead_days": "Số ngày giao", "channel": "Kênh"},
        ),
        width="stretch",
    )

    st.dataframe(delivery, hide_index=True)

    worst = delivery.loc[delivery["p90"].idxmax()]

    st.markdown(
        f"**P90 của {worst['channel']} là {worst['p90']:.0f} ngày** "
        f"trên {worst['line_count']:,.0f} dòng · "
        "Ưu tiên kiểm các đơn ở phần đuôi phân bố"
    )

    show_delivery_service(selected)

else:
    import json
    import duckdb

    report = Path(__file__).resolve().parents[1] / (
        "artifacts/evidence/gold_core.json"
    )

    if report.exists():
        st.json(json.loads(report.read_text()))

    with duckdb.connect() as db:
        rules = db.execute(
            """
            SELECT unnest(rule_ids) AS rule_id
            FROM read_parquet(?)
        """,
            [paths["event_audit"]],
        ).df()

    st.caption(
        "Chất lượng tính trên toàn bộ bản xuất, độc lập bộ lọc doanh thu"
    )

    if rules.empty:
        st.success("Không có lỗi Silver trong lượt sạch")
    else:
        counts = rules.value_counts().reset_index(name="số lỗi")
        st.bar_chart(counts, x="rule_id", y="số lỗi")
        st.dataframe(counts)

    sample = report.with_name("dq.json")
    if sample.exists():
        dq = json.loads(sample.read_text())

        st.subheader("Lượt cài lỗi riêng để kiểm pipeline")
        st.caption("Namespace dq · Seed 42 · Không trộn vào doanh thu core")

        st.dataframe(
            pd.DataFrame(
                {
                    "Bước": ["Bronze", "Audit", "Quarantine", "Silver"],
                    "Số dòng": [
                        dq["bronze_messages"],
                        dq["audited_messages"],
                        dq["quarantine"],
                        dq["silver_rows"],
                    ],
                }
            ),
            hide_index=True,
        )

        counts = pd.DataFrame(
            list(dq["rules"].items()), columns=["Luật", "Số lượt vi phạm"]
        )
        st.bar_chart(counts, x="Luật", y="Số lượt vi phạm")
        st.caption("Một message có thể vi phạm nhiều luật")

st.download_button(
    "Tải dữ liệu đang lọc",
    selected.to_csv(index=False).encode("utf-8"),
    file_name="contoso_filtered.csv",
    mime="text/csv",
)
