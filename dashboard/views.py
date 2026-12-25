"""Các trang phân tích bổ sung, chỉ tính khi được mở"""

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from dashboard.business import (
    basket_metrics,
    concentration,
    customer_summary,
    daily_summary,
    delivery_service,
    discount_rows,
    discount_scenario,
    discount_summary,
    geography_summary,
    order_summary,
    product_summary,
)


def show_table(frame, filename):
    display = frame.copy()

    percentages = {
        "margin": "Biên lãi (%)",
        "online_share": "Tỷ trọng Online (%)",
        "weighted_discount": "Chiết khấu có trọng số (%)",
        "revenue_share": "Tỷ trọng doanh thu (%)",
        "cumulative_share": "Doanh thu lũy kế (%)",
        "late_rate": "Đơn quá ngưỡng (%)",
    }

    for name in percentages:
        if name in display:
            display[name] = display[name] * 100

    display = display.round(2).rename(
        columns={
            **percentages,
            "business_date": "Ngày đặt",
            "customer_key": "Mã khách",
            "product_key": "Mã sản phẩm",
            "product_name": "Sản phẩm",
            "category": "Nhóm hàng",
            "brand": "Thương hiệu",
            "revenue_usd": "Doanh thu USD",
            "gross_profit_usd": "Lãi gộp USD",
            "quantity": "Số lượng",
            "orders": "Số đơn",
            "customers": "Số khách",
            "aov": "AOV USD",
            "ma7": "MA7 USD",
            "last_order": "Lần mua cuối",
            "recency_days": "Ngày từ lần mua cuối",
            "segment": "Nhóm khách trong kỳ",
            "rank": "Hạng",
            "abc": "Nhóm ABC",
            "customer_country": "Quốc gia khách",
            "online_revenue": "Doanh thu Online USD",
            "p90_days": "P90 ngày giao",
            "discount_band": "Mức chiết khấu",
            "line_count": "Số dòng hàng",
            "list_revenue": "Niêm yết USD",
            "discount_usd": "Chiết khấu USD",
            "revenue_per_unit": "Doanh thu / sản phẩm USD",
            "channel": "Kênh",
            "late_orders": "Số đơn quá ngưỡng",
            "late_revenue": "Doanh thu gắn đơn quá ngưỡng USD",
        }
    )

    st.dataframe(display, hide_index=True, width="stretch")
    st.caption("CSV giữ tên cột gốc và giá trị chưa làm tròn")

    st.download_button(
        "Tải bảng phân tích này",
        frame.to_csv(index=False).encode("utf-8-sig"),
        file_name=filename,
        mime="text/csv",
    )


def show_trends(frame, start, end):
    st.subheader("Xu hướng và nhịp bán hàng")

    daily = daily_summary(frame, start, end)
    basket = basket_metrics(frame)

    columns = st.columns(3)
    columns[0].metric("Số đơn", f"{basket['orders']:,}")
    columns[1].metric("Giá trị đơn trung bình", f"${basket['aov']:,.2f}")
    columns[2].metric("Sản phẩm / đơn", f"{basket['units_per_order']:.2f}")

    figure = go.Figure()
    figure.add_scatter(
        x=daily["business_date"],
        y=daily["revenue_usd"],
        name="Doanh thu ngày",
        mode="lines+markers",
    )
    figure.add_scatter(
        x=daily["business_date"],
        y=daily["ma7"],
        name="Trung bình trượt 7 ngày",
        line={"width": 3, "dash": "dash"},
    )
    figure.update_layout(
        title="Doanh thu thực tế và xu hướng 7 ngày",
        xaxis_title="Ngày đặt hàng",
        yaxis_title="USD",
        hovermode="x unified",
    )
    st.plotly_chart(figure, width="stretch")

    mix = (
        frame.groupby(["business_date", "channel"])["revenue_usd"]
        .sum()
        .unstack(fill_value=0)
    )
    mix.index = pd.to_datetime(mix.index)
    mix = mix.reindex(pd.date_range(start, end), fill_value=0)
    mix = (
        mix.rename_axis("Ngày")
        .reset_index()
        .melt("Ngày", var_name="Kênh", value_name="Doanh thu USD")
    )

    st.plotly_chart(
        px.area(
            mix,
            x="Ngày",
            y="Doanh thu USD",
            color="Kênh",
            title="Đóng góp của từng kênh theo ngày",
        ),
        width="stretch",
    )

    calendar = daily.assign(
        week=daily["business_date"].dt.strftime("%G-W%V"),
        weekday=daily["business_date"].dt.dayofweek,
    )
    matrix = (
        calendar.pivot(
            index="week", columns="weekday", values="revenue_usd"
        ).reindex(columns=range(7))
        / 1_000_000
    )
    matrix.columns = ["T2", "T3", "T4", "T5", "T6", "T7", "CN"]

    st.plotly_chart(
        px.imshow(
            matrix,
            text_auto=".2f",
            aspect="auto",
            color_continuous_scale="Blues",
            title="Lịch doanh thu theo tuần · Triệu USD",
            labels={"x": "Thứ", "y": "Tuần ISO", "color": "Triệu USD"},
        ),
        width="stretch",
    )

    if len(daily) >= 14:
        current = daily.tail(7)["revenue_usd"].sum()
        previous = daily.iloc[-14:-7]["revenue_usd"].sum()

        if previous:
            growth = current / previous - 1
            st.markdown(
                f"**7 ngày cuối đạt ${current:,.0f}, "
                f"thay đổi {growth:+.1%} so với 7 ngày liền trước** · "
                "Kiểm tiếp theo kênh và nhóm hàng trước khi lập kế hoạch"
            )

            prior_orders = daily.iloc[-14:-7]["orders"].sum()
            current_orders = daily.tail(7)["orders"].sum()

            if prior_orders and current_orders:
                prior_aov = previous / prior_orders
                current_aov = current / current_orders
                volume_effect = (current_orders - prior_orders) * prior_aov
                value_effect = current_orders * (current_aov - prior_aov)

                st.markdown(
                    f"- Phần chênh do số đơn: **${volume_effect:+,.0f}**\n"
                    f"- Phần chênh do AOV: **${value_effect:+,.0f}**\n"
                    "- Đây là phân rã số học, chưa giải thích nguyên nhân"
                )
        else:
            st.info(
                "Kỳ trước có doanh thu 0, không tính tăng trưởng phần trăm"
            )
    else:
        st.info("Chọn ít nhất 14 ngày để so sánh hai kỳ 7 ngày đủ độ dài")

    weekday = (
        daily.assign(weekday=daily["business_date"].dt.dayofweek)
        .groupby("weekday")
        .agg(revenue=("revenue_usd", "mean"), days=("business_date", "count"))
    )
    best_day = weekday["revenue"].idxmax()
    names = [
        "Thứ Hai",
        "Thứ Ba",
        "Thứ Tư",
        "Thứ Năm",
        "Thứ Sáu",
        "Thứ Bảy",
        "CN",
    ]
    st.markdown(
        f"**{names[best_day]} có doanh thu bình quân cao nhất, "
        f"${weekday.loc[best_day, 'revenue']:,.0f}/ngày** · "
        f"Mẫu gồm {int(weekday.loc[best_day, 'days'])} ngày, "
        "so theo bình quân để tránh lệch vì số lần xuất hiện từng thứ"
    )

    with st.expander("Cách tính và giới hạn"):
        st.markdown(
            "- AOV = tổng doanh thu / số `order_key` khác nhau\n"
            "- Sản phẩm / đơn = tổng số lượng / số đơn\n"
            "- MA7 chỉ xuất hiện khi đủ 7 ngày trong kỳ lọc\n"
            "- Ngày không có dòng bán được tính 0 trong kỳ đã đối soát\n"
            "- Ô lịch trống nằm ngoài khoảng ngày đang chọn\n"
            "- Một tháng chưa đủ để kết luận xu hướng mùa vụ dài hạn"
        )

    show_table(daily, "xu_huong_theo_ngay.csv")


def show_products(frame):
    st.subheader("Danh mục, sản phẩm và mức tập trung doanh thu")

    if frame["revenue_usd"].sum() <= 0:
        st.info("Cần doanh thu dương để phân tích tỷ trọng")
        return

    products = product_summary(frame)
    top_n = st.slider("Số sản phẩm trong biểu đồ", 10, 100, 30, step=10)
    top = products.head(top_n).copy()
    top["Nhãn sản phẩm"] = (
        top["product_name"] + " · " + top["product_key"].astype(str)
    )

    st.plotly_chart(
        px.treemap(
            top,
            path=["category", "brand", "Nhãn sản phẩm"],
            values="revenue_usd",
            color="margin",
            color_continuous_scale="Blues",
            title=f"Cơ cấu doanh thu của {len(top)} sản phẩm đứng đầu",
            labels={"revenue_usd": "Doanh thu USD", "margin": "Biên lãi"},
        ),
        width="stretch",
    )

    pareto = make_subplots(specs=[[{"secondary_y": True}]])
    pareto.add_bar(
        x=top["rank"], y=top["revenue_usd"], name="Doanh thu sản phẩm"
    )
    pareto.add_scatter(
        x=top["rank"],
        y=top["cumulative_share"] * 100,
        name="Tỷ trọng lũy kế toàn danh mục",
        secondary_y=True,
        mode="lines+markers",
    )
    pareto.add_hline(y=80, secondary_y=True, line_dash="dot")
    pareto.update_yaxes(title_text="USD", secondary_y=False)
    pareto.update_yaxes(
        title_text="Lũy kế %", range=[0, 105], secondary_y=True
    )
    pareto.update_layout(title="Pareto doanh thu", xaxis_title="Hạng sản phẩm")
    st.plotly_chart(pareto, width="stretch")

    abc = products.groupby("abc", as_index=False).agg(
        products=("product_key", "count"),
        revenue_usd=("revenue_usd", "sum"),
        quantity=("quantity", "sum"),
    )
    st.plotly_chart(
        px.pie(
            abc,
            names="abc",
            values="revenue_usd",
            hole=0.55,
            title="Doanh thu theo nhóm ABC · Toàn danh mục đang lọc",
            hover_data=["products", "quantity"],
        ),
        width="stretch",
    )

    required = products.loc[products["cumulative_share"] >= 0.8].iloc[0]
    top_share = top["revenue_share"].sum()
    st.markdown(
        f"**Cần {int(required['rank']):,}/{len(products):,} sản phẩm "
        f"để đạt ít nhất 80% doanh thu** · Top {len(top)} hiện đóng góp "
        f"{top_share:.1%}, dùng để ưu tiên theo dõi danh mục"
    )

    categories = products.groupby("category")[
        ["revenue_usd", "gross_profit_usd"]
    ].sum()
    largest = categories["revenue_usd"].idxmax()
    category_margin = (
        categories.loc[largest, "gross_profit_usd"]
        / categories.loc[largest, "revenue_usd"]
    )
    st.markdown(
        f"**{largest} có doanh thu cao nhất, biên lãi {category_margin:.1%}** "
        "· Đối chiếu mức tập trung thương hiệu và sản phẩm trong treemap"
    )

    with st.expander("Cách tính ABC và Pareto"):
        st.markdown(
            "- Xếp sản phẩm theo doanh thu giảm dần\n"
            "- A cộng đến ngưỡng 80%, B cộng tiếp đến 95%, còn lại là C\n"
            "- Sản phẩm đưa tổng vượt ngưỡng vẫn thuộc nhóm đang cộng\n"
            "- Biên lãi = tổng lãi / tổng doanh thu của sản phẩm\n"
            "- Treemap và cột Pareto chỉ vẽ top N\n"
            "- ABC và mốc 80% tính trên toàn bộ sản phẩm\n"
            "- Doanh số không đủ để kết luận thiếu tồn kho hay mất bán"
        )

    show_table(products, "phan_tich_san_pham_abc.csv")


def show_customers(frame, end):
    st.subheader("Khách hàng, giá trị đơn và mua lặp lại")

    customers = customer_summary(frame, end)
    orders = order_summary(frame)
    stats = concentration(customers)

    columns = st.columns(3)
    columns[0].metric("Khách có mua", f"{len(customers):,}")
    columns[1].metric(
        "Khách mua ≥2 đơn trong kỳ", f"{stats['repeat_share']:.1%}"
    )
    share = stats["top_share"]
    columns[2].metric("Doanh thu từ top 10% khách", f"{share:.1%}")

    sample = customers.sample(min(2000, len(customers)), random_state=42)
    st.plotly_chart(
        px.scatter(
            sample,
            x="recency_days",
            y="revenue_usd",
            size="orders",
            color="segment",
            hover_data=["customer_key", "quantity"],
            render_mode="webgl",
            title="Gần đây · Tần suất · Chi tiêu trong kỳ",
            labels={
                "recency_days": "Số ngày từ lần mua cuối đến cuối kỳ lọc",
                "revenue_usd": "Chi tiêu USD",
                "orders": "Số đơn",
                "segment": "Nhóm theo kỳ",
            },
        ),
        width="stretch",
    )
    st.caption(
        "Bubble dùng mẫu tối đa 2.000 khách để vẽ nhẹ, "
        "KPI và bảng dùng toàn bộ"
    )

    ascending = customers["revenue_usd"].sort_values().to_numpy()
    total = ascending.sum()

    if total > 0:
        lorenz = go.Figure()
        lorenz.add_scatter(
            x=np.linspace(0, 100, len(ascending) + 1),
            y=np.r_[0, ascending.cumsum() / total * 100],
            name="Phân bố thực tế",
            fill="tozeroy",
        )
        lorenz.add_scatter(
            x=[0, 100], y=[0, 100], name="Phân bố đều", line={"dash": "dash"}
        )
        lorenz.update_layout(
            title="Đường Lorenz · Mức tập trung doanh thu khách hàng",
            xaxis_title="% khách, xếp từ chi tiêu thấp đến cao",
            yaxis_title="% doanh thu lũy kế",
        )
        st.plotly_chart(lorenz, width="stretch")

    st.plotly_chart(
        px.box(
            orders,
            x="channel",
            y="revenue_usd",
            color="channel",
            points=False,
            title="Phân bố giá trị đơn hàng theo kênh",
            labels={"channel": "Kênh", "revenue_usd": "Giá trị đơn USD"},
        ),
        width="stretch",
    )
    st.markdown(
        f"**{stats['top_count']:,} khách đứng đầu đóng góp {share:.1%} "
        f"doanh thu, {stats['repeat_share']:.1%} khách có ít nhất hai đơn** · "
        "Theo dõi mức phụ thuộc nhóm chi tiêu lớn và hành vi mua trong kỳ"
    )

    repeat = customers.loc[customers["orders"] >= 2]
    repeat_revenue = repeat["revenue_usd"].sum()

    if total > 0 and not repeat.empty:
        repeat_aov = repeat_revenue / repeat["orders"].sum()
        st.markdown(
            f"**Nhóm mua lặp lại tạo {repeat_revenue / total:.1%} doanh thu, "
            f"AOV ${repeat_aov:,.2f}** · Có thể theo dõi nhóm này riêng, "
            "chưa kết luận đây là hiệu quả của chương trình giữ chân"
        )

    with st.expander("Cách tính và phạm vi khách hàng"):
        st.markdown(
            "- Recency = cuối kỳ lọc − ngày mua cuối trong kỳ\n"
            "- Frequency = số đơn khác nhau của khách trong kỳ\n"
            "- Monetary = doanh thu USD của khách trong kỳ\n"
            "- Top 10% lấy số khách làm tròn lên, xếp theo chi tiêu\n"
            "- Nhóm chi tiêu P90 được ưu tiên trước nhóm mua lặp lại\n"
            "- Đây chưa phải retention cohort, CLV hay dự đoán churn\n"
            "- Không gọi khách một đơn là khách mới vì chưa có toàn lịch sử"
        )

    show_table(
        customers.sort_values("revenue_usd", ascending=False),
        "khach_hang_trong_ky.csv",
    )


def show_geography(frame):
    st.subheader("Thị trường theo quốc gia của khách hàng")

    geo = geography_summary(frame)
    mix = frame.groupby(["customer_country", "channel"], as_index=False)[
        "revenue_usd"
    ].sum()

    st.plotly_chart(
        px.bar(
            mix,
            x="revenue_usd",
            y="customer_country",
            color="channel",
            orientation="h",
            title="Quy mô và cơ cấu kênh từng thị trường",
            labels={
                "revenue_usd": "Doanh thu USD",
                "customer_country": "Quốc gia khách hàng",
                "channel": "Kênh",
            },
        ),
        width="stretch",
    )

    matrix = frame.pivot_table(
        index="customer_country",
        columns="category",
        values="revenue_usd",
        aggfunc="sum",
        fill_value=0,
    )
    shares = matrix.div(matrix.sum(axis=1).replace(0, np.nan), axis=0) * 100

    st.plotly_chart(
        px.imshow(
            shares,
            text_auto=".1f",
            aspect="auto",
            color_continuous_scale="Teal",
            title="Nhóm hàng chiếm bao nhiêu % doanh thu từng quốc gia",
            labels={
                "x": "Nhóm hàng",
                "y": "Quốc gia khách hàng",
                "color": "% doanh thu quốc gia",
            },
        ),
        width="stretch",
    )

    st.plotly_chart(
        px.scatter(
            geo,
            x="revenue_usd",
            y="margin",
            size="orders",
            color="online_share",
            text="customer_country",
            hover_data=["aov", "customers", "p90_days"],
            title="Quy mô, biên lãi và tỷ trọng Online",
            labels={
                "revenue_usd": "Doanh thu USD",
                "margin": "Biên lãi",
                "online_share": "Tỷ trọng Online",
            },
        ),
        width="stretch",
    )

    leader = geo.iloc[0]
    share = leader["revenue_usd"] / geo["revenue_usd"].sum()
    st.markdown(
        f"**{leader['customer_country']} đóng góp {share:.1%} doanh thu, "
        f"biên lãi {leader['margin']:.1%}** · So cơ cấu nhóm hàng trước "
        "khi áp dụng cùng chính sách bán cho các thị trường"
    )

    meaningful = geo.loc[geo["revenue_usd"] >= geo["revenue_usd"].sum() * 0.1]

    if len(meaningful) > 1:
        lowest = meaningful.loc[meaningful["margin"].idxmin()]
        st.markdown(
            "**Trong các thị trường chiếm ít nhất 10% doanh thu, "
            f"{lowest['customer_country']} có biên lãi thấp nhất "
            f"({lowest['margin']:.1%})** · Kiểm cơ cấu nhóm hàng và chiết khấu"
        )

    st.caption(
        "Quốc gia lấy từ hồ sơ khách, không khẳng định đây là địa chỉ giao "
        "· Tất cả số tiền đã dùng cùng đơn vị USD"
    )

    with st.expander("Cách tính"):
        st.markdown(
            "- Heatmap: doanh thu nhóm hàng / tổng doanh thu cùng quốc gia\n"
            "- Mỗi hàng heatmap cộng thành 100% khi có doanh thu\n"
            "- Tỷ trọng Online = doanh thu Online / tổng doanh thu quốc gia\n"
            "- AOV và biên lãi tính lại từ tổng, không trung bình các nhóm\n"
            "- P90 trong bảng tính từ dòng hàng của quốc gia đang xét"
        )

    show_table(geo, "thi_truong_khach_hang.csv")


def show_discounts(frame):
    st.subheader("Chiết khấu và cầu nối lãi gộp")

    rows = discount_rows(frame)
    summary = discount_summary(frame)

    listed = rows["list_revenue"].sum()
    discount = rows["discount_usd"].sum()
    revenue = rows["revenue_usd"].sum()
    cost = rows["cost_usd"].sum()
    weighted = discount / listed if listed else None

    columns = st.columns(3)
    columns[0].metric("Giảm so với niêm yết", f"${discount:,.0f}")
    columns[1].metric(
        "Chiết khấu có trọng số", f"{weighted:.1%}" if listed else "N/A"
    )
    columns[2].metric(
        "Dòng hàng có giảm giá", f"{(rows['discount_usd'] > 0).mean():.1%}"
    )

    bridge = go.Figure(
        go.Waterfall(
            x=["Niêm yết", "Chiết khấu", "Doanh thu", "Giá vốn", "Lãi gộp"],
            measure=["absolute", "relative", "total", "relative", "total"],
            y=[listed, -discount, 0, -cost, 0],
            customdata=[listed, -discount, revenue, -cost, revenue - cost],
            hovertemplate="%{x}: %{customdata:,.2f} USD<extra></extra>",
        )
    )
    bridge.update_layout(
        title="Từ giá niêm yết đến lãi gộp", yaxis_title="USD"
    )
    st.plotly_chart(bridge, width="stretch")

    st.plotly_chart(
        px.bar(
            summary,
            x="discount_band",
            y="revenue_usd",
            color="margin",
            color_continuous_scale="Blues",
            hover_data=["quantity", "line_count", "weighted_discount"],
            category_orders={
                "discount_band": list(rows["discount_band"].cat.categories)
            },
            title="Doanh thu và biên lãi theo mức chiết khấu",
            labels={
                "discount_band": "Mức giảm giá mỗi dòng",
                "revenue_usd": "Doanh thu USD",
                "margin": "Biên lãi",
            },
        ),
        width="stretch",
    )

    st.plotly_chart(
        px.violin(
            rows,
            x="discount_band",
            y="line_margin",
            box=True,
            points=False,
            category_orders={
                "discount_band": list(rows["discount_band"].cat.categories)
            },
            title="Phân bố biên lãi dòng hàng theo mức giảm giá",
            labels={
                "discount_band": "Mức giảm giá",
                "line_margin": "Biên lãi",
            },
        ),
        width="stretch",
    )

    if revenue > 0:
        st.markdown(
            f"**Tổng chiết khấu ${discount:,.0f} từ giá niêm yết, "
            f"còn ${revenue - cost:,.0f} lãi gộp** · Kiểm những nhóm "
            "giảm giá cao nhưng biên lãi thấp trước khi mở rộng ưu đãi"
        )

    st.markdown("**Thử kịch bản giảm chiết khấu**")
    points = st.slider("Giảm chiết khấu bao nhiêu điểm %", 0.0, 5.0, 1.0, 0.5)
    scenario = discount_scenario(frame, points)

    st.metric(
        "Lãi gộp tăng trong giả định",
        f"${scenario['recovered_usd']:,.0f}",
    )
    st.caption(
        "Giữ nguyên số lượng và giá vốn, giảm tối đa mức đang chiết khấu "
        "của từng dòng · Đây là phép thử độ nhạy, chưa tính phản ứng nhu cầu"
    )

    with st.expander("Công thức và cách đọc"):
        st.markdown(
            "- Niêm yết = Σ(số lượng × đơn giá niêm yết USD)\n"
            "- Chiết khấu = niêm yết − doanh thu thuần\n"
            "- Chiết khấu có trọng số = tổng chiết khấu / tổng niêm yết\n"
            "- Biên lãi nhóm = tổng lãi / tổng doanh thu của nhóm\n"
            "- Violin thể hiện phân bố từng dòng, không phải biên lãi nhóm\n"
            "- Nhãn 5–10% nghĩa là trên 5% đến hết 10%\n"
            "- Giá niêm yết 0 được tách riêng, không chia cho 0\n"
            "- Tương quan chiết khấu và doanh số "
            "chưa chứng minh quan hệ nhân quả"
        )

    show_table(summary, "chiet_khau_va_bien_lai.csv")


def show_delivery_service(frame):
    st.subheader("Kiểm ngưỡng giao hàng theo đơn")

    threshold = st.slider("Ngưỡng số ngày giao giả định", 0, 10, 3)
    service = delivery_service(frame, threshold)

    chart = service[["channel", "late_rate"]].copy()
    chart["Trong ngưỡng"] = (1 - chart["late_rate"]) * 100
    chart["Quá ngưỡng"] = chart.pop("late_rate") * 100

    st.plotly_chart(
        px.bar(
            chart,
            x="channel",
            y=["Trong ngưỡng", "Quá ngưỡng"],
            title="Tỷ lệ đơn theo ngưỡng giao đang chọn",
            labels={
                "channel": "Kênh",
                "value": "% đơn",
                "variable": "Trạng thái",
            },
            color_discrete_map={
                "Trong ngưỡng": "#218c74",
                "Quá ngưỡng": "#d35400",
            },
        ),
        width="stretch",
    )

    worst = service.loc[service["late_rate"].idxmax()]
    st.markdown(
        f"**{worst['channel']}: {int(worst['late_orders']):,} đơn "
        f"({worst['late_rate']:.1%}) giao quá {threshold} ngày** · "
        f"Doanh thu gắn với các đơn này là ${worst['late_revenue']:,.0f}"
    )
    st.caption(
        "Mỗi đơn lấy số ngày giao lớn nhất trong các dòng hàng "
        "· Ngưỡng giả định, chưa phải SLA chính thức hay doanh thu mất đi"
    )

    show_table(service, "giao_hang_theo_nguong.csv")
