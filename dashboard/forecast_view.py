"""Đọc kết quả dự báo đã tính, không nạp model trong Streamlit"""

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]


@st.cache_data(max_entries=2)
def load_results(folder, stamp):
    directory = Path(folder)

    return {
        "scores": pd.read_csv(directory / "leaderboard.csv"),
        "performance": pd.read_csv(directory / "performance.csv"),
        "horizon": pd.read_csv(directory / "horizon_metrics.csv"),
        "forecasts": pd.read_parquet(
            directory / "forecasts_all_models.parquet"
        ),
        "series": pd.read_parquet(directory / "series.parquet"),
        "backtest": pd.read_parquet(
            directory / "backtest_predictions.parquet"
        ),
        "selected": json.loads(
            (directory / "selected_model.json").read_text()
        ),
        "dataset": json.loads((directory / "dataset.json").read_text()),
    }


def show_forecasts():
    st.subheader("Dự báo nhu cầu và so sánh mô hình")

    folder = ROOT / "artifacts/ml"
    ready = folder / "selected_model.json"

    if not ready.exists():
        st.info("Chưa có kết quả, cần hoàn thành backtest sáu tháng trước")
        return

    result = load_results(str(folder), ready.stat().st_mtime_ns)
    choice = result["selected"]
    dataset = result["dataset"]
    settings = dataset.get("forecast_config", {})
    context_days = settings.get("context_days", 112)
    series_count = len(dataset["selected_series"])
    scores = result["scores"]
    performance = result["performance"]
    models = performance["model"].tolist()

    st.caption(
        "Dữ liệu 01–06/2024 từ Gold history, chọn 5 nhóm bằng số lượng 01–04 "
        "· CPU 2 thread, các model dùng cùng cutoff và horizon"
    )
    st.success(f"Mô hình được chọn bằng validation: {choice['model']}")

    selected_test = scores.loc[
        (scores["model"] == choice["model"]) & (scores["split"] == "test")
    ].iloc[0]
    selected_perf = performance.loc[
        performance["model"] == choice["model"]
    ].iloc[0]

    columns = st.columns(4)
    columns[0].metric(
        "WAPE validation", f"{choice['validation_wape_pct']:.2f}%"
    )
    columns[1].metric("WAPE test", f"{selected_test['wape_pct']:.2f}%")
    columns[2].metric(
        f"Inference / {series_count} chuỗi",
        f"{selected_perf['inference_median_seconds'] * 1000:.1f} ms",
    )
    columns[3].metric(
        "Peak RAM tiến trình", f"{selected_perf['peak_process_mib']:.0f} MiB"
    )

    options = {
        "WAPE (%)": "wape_pct",
        "MAE": "mae",
        "RMSE": "rmse",
        "Bias (%)": "bias_pct",
        "Coverage P10–P90 (%)": "coverage80_pct",
        "Pinball trung bình": "mean_pinball",
    }
    metric_label = st.selectbox("Chỉ số so sánh", list(options))
    metric = options[metric_label]

    st.plotly_chart(
        px.bar(
            scores,
            x="model",
            y=metric,
            color="split",
            barmode="group",
            title=f"So sánh {metric_label} trên cùng dữ liệu",
            labels={
                "model": "Mô hình",
                metric: metric_label,
                "split": "Tập đánh giá",
            },
        ),
        width="stretch",
    )
    st.caption("Baseline không có P10/P90, các chỉ số phân vị được để trống")

    tradeoff = scores.loc[scores["split"] == "validation"].merge(
        performance, on="model", validate="one_to_one"
    )
    st.plotly_chart(
        px.scatter(
            tradeoff,
            x="inference_median_seconds",
            y="wape_pct",
            size="peak_process_mib",
            color="model",
            hover_data=["load_seconds"],
            title="Độ chính xác, độ trễ và bộ nhớ",
            labels={
                "inference_median_seconds": "Giây / 5 chuỗi × 7 ngày",
                "wape_pct": "WAPE validation %",
                "model": "Mô hình",
                "peak_process_mib": "Peak MiB",
            },
        ),
        width="stretch",
    )

    horizon = result["horizon"].loc[result["horizon"]["split"] == "test"]
    st.plotly_chart(
        px.line(
            horizon,
            x="horizon",
            y="wape_pct",
            color="model",
            markers=True,
            title="Sai số test theo ngày dự báo thứ 1–7",
            labels={
                "horizon": "Ngày thứ",
                "wape_pct": "WAPE %",
                "model": "Mô hình",
            },
        ),
        width="stretch",
    )

    model = st.selectbox(
        "Xem dự báo của mô hình", models, index=models.index(choice["model"])
    )
    name = st.selectbox("Nhóm hàng", dataset["selected_series"])
    actual = (
        result["series"].loc[result["series"]["series_id"] == name].tail(28)
    )
    future = (
        result["forecasts"]
        .loc[
            (result["forecasts"]["model"] == model)
            & (result["forecasts"]["series_id"] == name)
        ]
        .sort_values("ds")
    )

    figure = go.Figure()

    if future["p10"].notna().all():
        figure.add_scatter(
            x=future["ds"],
            y=future["p90"],
            line={"width": 0},
            showlegend=False,
        )
        figure.add_scatter(
            x=future["ds"],
            y=future["p10"],
            line={"width": 0},
            fill="tonexty",
            fillcolor="rgba(31,119,180,0.18)",
            name="P10–P90",
        )

    figure.add_scatter(x=actual["ds"], y=actual["y"], name="Đã quan sát")
    figure.add_scatter(
        x=future["ds"],
        y=future["p50"],
        name="Dự báo P50",
        line={"dash": "dash"},
    )
    figure.update_layout(
        title=f"{name} · Dự báo {future['ds'].min():%d/%m}–"
        f"{future['ds'].max():%d/%m/%Y}",
        xaxis_title="Ngày",
        yaxis_title="Số lượng sản phẩm",
        hovermode="x unified",
    )
    st.plotly_chart(figure, width="stretch")

    backtest = (
        result["backtest"]
        .loc[
            (result["backtest"]["model"] == model)
            & (result["backtest"]["split"] == "test")
        ]
        .copy()
    )
    backtest["absolute_error"] = (backtest["p50"] - backtest["y"]).abs()
    matrix = backtest.pivot_table(
        index="series_id",
        columns="horizon",
        values="absolute_error",
        aggfunc="mean",
    )
    st.plotly_chart(
        px.imshow(
            matrix,
            text_auto=".1f",
            aspect="auto",
            color_continuous_scale="OrRd",
            title="MAE test theo nhóm hàng và horizon",
            labels={"x": "Ngày dự báo thứ", "y": "Nhóm hàng", "color": "MAE"},
        ),
        width="stretch",
    )

    st.markdown(
        f"**{choice['model']} đạt WAPE test "
        f"{selected_test['wape_pct']:.2f}%** "
        "· So cả sai số, thời gian và RAM khi chọn cách chạy trên laptop"
    )
    st.caption(
        "WAPE mô tả tổng sai số tuyệt đối trên tổng lượng bán, không phải "
        "tỷ lệ dự báo đúng · Dải 80% cần đối chiếu coverage thực đo"
    )

    with st.expander("Cách chia tập và giới hạn"):
        st.write(choice["reason"])
        st.markdown(
            "- Validation: 06/05–02/06, test: 03/06–30/06/2024\n"
            f"- Mỗi cutoff chỉ đọc tối đa {context_days} ngày quá khứ\n"
            "- Chronos chạy zero-shot, baseline lặp lại tuần gần nhất\n"
            "- Số bán chưa phản ánh nhu cầu bị mất khi hết tồn kho\n"
            "- Dữ liệu mô phỏng, lịch sử ngắn, chưa kết luận hiệu quả thực tế"
        )

    st.dataframe(scores.round(3), hide_index=True)
    st.dataframe(performance.round(3), hide_index=True)
    st.download_button(
        "Tải bảng so sánh mô hình",
        scores.to_csv(index=False).encode(),
        file_name="so_sanh_mo_hinh.csv",
        mime="text/csv",
    )
    st.download_button(
        "Tải dự báo đang chọn",
        future.to_csv(index=False).encode("utf-8-sig"),
        file_name="du_bao_7_ngay.csv",
        mime="text/csv",
    )
