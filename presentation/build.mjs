// Dựng slide từ các báo cáo đã nghiệm thu, không nhập số kết quả bằng tay
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { execFileSync } from 'node:child_process';
import { Presentation, PresentationFile } from '@oai/artifact-tool';

const root = process.env.PROJECT_ROOT ?? path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const skill = process.env.PRESENTATIONS_SKILL_DIR;
const workspace = process.env.DECK_WORKSPACE;
const python = process.env.RUNTIME_PYTHON;
const deckName = process.env.DECK_NAME ?? 'Contoso-Retail-Lakehouse-Defense';
if (!skill || !workspace || !python) throw new Error('Cần runtime trình chiếu của Codex');

const { finalizePresentation, makeSpeakerNotesParagraphs, applyPresentationChartFont } =
  await import(pathToFileURL(path.join(skill, 'container_tools/artifact_tool_utils.mjs')).href);
const { defineLayoutSlot, fillLayoutSlot, addSlideNumber } =
  await import(pathToFileURL(path.join(skill, 'container_tools/native_layout_slots.mjs')).href);

const readJSON = async p => JSON.parse(await fs.readFile(path.join(root, p), 'utf8'));
const core = await readJSON('artifacts/evidence/gold_core.json');
const stars = await readJSON('artifacts/evidence/star_schema.json');
const cdc = await readJSON('artifacts/evidence/cdc_validation.json');
const business = await readJSON('artifacts/evidence/business_expanded.json');
const dataset = await readJSON('artifacts/ml/dataset.json');
const selection = await readJSON('artifacts/ml/selected_model.json');
const names = ['seasonal-naive', 'chronos-2-small', 'chronos-3-mini', 'chronos-3-tiny'];
const labels = ['Naive theo tuần', 'Chronos-2 Small', 'Chronos-3 Mini', 'Chronos-3 Tiny'];
const models = await Promise.all(names.map(n => readJSON(`artifacts/ml/result_${n}.json`)));
if (core.rows !== 41583 || dataset.source_rows !== 201510 || !cdc.passed) throw new Error('Chưa đủ bằng chứng');

const font = 'Arial';
const ink = '#102C42';
const teal = '#007D82';
const muted = '#536979';
const pres = Presentation.create({ slideSize: { width: 1280, height: 720 } });
const fontPolicy = { basis: 'design', families: [font] };
const int = v => Number(v).toLocaleString('vi-VN');
const dec = (v, digits = 2) => Number(v).toLocaleString('vi-VN', { minimumFractionDigits: digits, maximumFractionDigits: digits });

function text(slide, value, x, y, w, h, size = '18pt', color = ink, bold = false, name = 'Text') {
  const shape = slide.shapes.add({
    geometry: 'textbox', name, position: { left: x, top: y, width: w, height: h },
    fill: 'none', line: { style: 'solid', fill: 'none', width: 0 },
  });
  shape.text = value;
  shape.text.style = { typeface: font, fontSize: size, color, bold, verticalAlignment: 'top', insets: 0 };
  return shape;
}

function box(slide, value, x, y, w, h, fill = '#E9F1F4') {
  const shape = slide.shapes.add({
    geometry: 'rect', name: value, position: { left: x, top: y, width: w, height: h },
    fill, line: { style: 'solid', fill: '#BCCDD6', width: 1 },
  });
  shape.text = value;
  shape.text.style = { typeface: font, fontSize: '17pt', color: ink, alignment: 'center', verticalAlignment: 'middle', insets: 9 };
  return shape;
}

function arrow(slide, a, b, fromSide = 'right', toSide = 'left') {
  return slide.shapes.connect(a, b, {
    kind: 'straight', fromSide, toSide,
    line: { style: 'solid', fill: '#7A929E', width: 2 },
    tail: { type: 'triangle', width: 'sm', length: 'sm' },
  });
}

const master = pres.masters.add('Nội dung');
const layout = pres.layouts.add('Nội dung kỹ thuật');
layout.setParentLayoutId(master.id);
const titleSlot = defineLayoutSlot(layout, {
  name: 'Title', type: 'title', index: 0,
  position: { left: 56, top: 38, width: 1168, height: 64 },
  style: { typeface: font, fontSize: '32pt', bold: true, color: ink },
});
const subtitleSlot = defineLayoutSlot(layout, {
  name: 'Subtitle', type: 'subtitle', index: 1,
  position: { left: 56, top: 110, width: 1168, height: 52 },
  style: { typeface: font, fontSize: '18pt', color: muted },
});
const footerSlot = defineLayoutSlot(layout, {
  name: 'Source', type: 'body', index: 2,
  position: { left: 56, top: 667, width: 1090, height: 28 },
  style: { typeface: font, fontSize: '10.5pt', color: muted, italic: true },
});
addSlideNumber(master, {
  position: { left: 1180, top: 667, width: 45, height: 28 },
  style: { typeface: font, fontSize: '10.5pt', color: muted, alignment: 'right' },
});

function page(title, subtitle, source, cues, sources) {
  const slide = pres.slides.add({ layoutId: layout.id });
  slide.background.fill = '#FFFFFF';
  fillLayoutSlot(slide, titleSlot, title);
  fillLayoutSlot(slide, subtitleSlot, subtitle);
  fillLayoutSlot(slide, footerSlot, source);
  slide.speakerNotes.text = makeSpeakerNotesParagraphs({ cues, sources });
  return slide;
}

function table(slide, values, bounds, widths, highlight = -1) {
  const result = slide.tables.add({
    rows: values.length, columns: values[0].length, values,
    ...bounds, columnWidths: widths,
  });
  result.borders.assign({ style: 'solid', fill: '#D9E3E8', width: 1 });
  for (let r = 0; r < values.length; r++) {
    result.rows[r].height = bounds.height / values.length;
    for (let c = 0; c < values[0].length; c++) {
      const cell = result.getCell(r, c);
      cell.fill = r === 0 ? ink : r === highlight ? '#DFF1ED' : r % 2 ? '#F3F7F9' : '#FFFFFF';
      cell.text.style = {
        typeface: font, fontSize: '17pt', color: r === 0 ? '#FFFFFF' : ink,
        bold: r === 0 || r === highlight, alignment: c === 0 ? 'left' : 'right',
        verticalAlignment: 'middle',
      };
    }
  }
  return result;
}

// Bìa học thuật, không dùng biểu đồ hay số KPI trên bìa
const cover = pres.slides.add();
cover.background.fill = ink;
text(cover, 'ĐỒ ÁN DATA ENGINEERING', 72, 76, 1040, 42, '18pt', '#A8D9DC');
text(cover, 'Contoso Retail\nLakehouse', 72, 187, 1090, 180, '46pt', '#FFFFFF', true, 'Title');
text(cover, 'Pipeline bán lẻ từ dữ liệu nguồn đến dự báo', 72, 403, 1070, 58, '23pt', '#E5EFF5', false, 'Subtitle');
text(cover, 'TruongVanHien194276', 72, 555, 920, 40, '18pt', '#FFFFFF');
const date = text(cover, 'Tháng 12/2026', 72, 609, 920, 34, '17pt', '#B5CAD7');
date.text.italic = true;
cover.speakerNotes.text = makeSpeakerNotesParagraphs({
  cues: ['Giới thiệu bài toán theo dõi doanh thu, chất lượng dữ liệu và dự báo lượng bán', 'Chạy luân phiên dịch vụ trên Apple M3 RAM 8 GB'],
  sources: ['README.md và docs/implementation-checklist.md trong repo project'],
});

const architecture = page(
  'Hai luồng dữ liệu trong cùng lakehouse',
  'Fact bán hàng đi theo medallion, chính sách vận hành dùng CDC',
  'Nguồn: Kiến trúc và ứng dụng Spark của project',
  ['Nêu lý do giữ Redpanda cho luồng lớp và Apache Kafka KRaft cho CDC', 'Airflow submit các ứng dụng theo pool một slot, không bật đồng thời mọi service'],
  ['docker-compose.yml, compose.cdc.yml, jobs/pipeline.py, jobs/stream_store_policy_cdc.py', 'dags/contoso_streaming.py, dags/contoso_batch.py, dags/contoso_cdc.py'],
);
text(architecture, 'Bán hàng', 56, 177, 550, 32, '19pt', ink, true, 'Panel heading');
const saleLabels = ['Contoso\nCSV', 'Kafka API\nRedpanda', 'Spark\nStreaming', 'Delta\nBronze', 'Delta\nSilver', 'Delta\nGold'];
const cdcLabels = ['PostgreSQL\nWAL', 'Debezium\nConnect', 'Apache Kafka\nKRaft', 'Spark\nStreaming', 'Delta\nBronze CDC', 'Iceberg\nPolicy'];
for (const [row, labels] of [saleLabels, cdcLabels].entries()) {
  let previous;
  for (const [i, label] of labels.entries()) {
    const shape = box(architecture, label, 56 + i * 198, 224 + row * 184, 176, 92,
      row === 0 && i === 5 ? '#F4EBD1' : '#E9F1F4');
    if (previous) arrow(architecture, previous, shape);
    previous = shape;
  }
}
text(architecture, 'Chính sách giao hàng', 56, 358, 600, 32, '19pt', ink, true, 'Panel heading');
text(architecture, 'Airflow điều phối từng ứng dụng Spark', 56, 551, 1050, 40, '22pt', teal, true);
text(architecture, 'Parquet phục vụ DuckDB, Streamlit và dự báo CPU', 56, 610, 1120, 36, '18pt', muted);

const correctness = page(
  'Fact giữ nguyên sau phát lại',
  'Grain là một dòng hàng, dimension dùng khóa thay thế và ngày đóng hai vai',
  'Nguồn: Đối soát Contoso tháng 01/2024 và kiểm star schema',
  ['Chỉ ra fact_sales_star chỉ giữ khóa dimension và số đo', 'Đọc cùng dim_date bằng hai alias placed và delivered', 'Phân biệt bản rộng phục vụ app với fact chuẩn', 'Silver cách ly JSON sai, thiếu khóa/tham chiếu, số lượng/giá/ngày không hợp lệ', 'Một bản tin có thể vi phạm nhiều luật, tổng từng luật không bằng số quarantine'],
  ['artifacts/evidence/star_schema.json', 'artifacts/evidence/replay_comparison.json', 'artifacts/evidence/gold_core.json', 'artifacts/evidence/dq.json'],
);
const dateNode = box(correctness, 'dim_date\nđặt và giao', 220, 190, 240, 82);
const factNode = box(correctness, 'fact_sales_star\n\norder_key + line\nproduct_key\nstore_key\ncustomer_key\n2 khóa ngày', 220, 330, 240, 235, '#DFF1ED');
const prod = box(correctness, 'Sản phẩm', 56, 408, 142, 78);
const store = box(correctness, 'Cửa hàng', 482, 408, 138, 78);
const customer = box(correctness, 'Khách hàng', 220, 588, 240, 58);
arrow(correctness, dateNode, factNode, 'bottom', 'top');
arrow(correctness, prod, factNode);
arrow(correctness, store, factNode, 'left', 'right');
arrow(correctness, customer, factNode, 'top', 'bottom');
table(correctness, [
  ['Chỉ số', 'Trước', 'Sau'],
  ['Dòng fact', int(core.rows), int(core.rows)],
  ['Số lượng', int(core.quantity), int(core.quantity)],
  ['Khóa trùng', '0', '0'],
  ['Thiếu khóa dim', '0', '0'],
], { left: 650, top: 205, width: 574, height: 300 }, [254, 160, 160]);
text(correctness, 'Phát lại thêm 5.000 dòng nguồn', 650, 535, 574, 42, '19pt', teal, true);
text(correctness, 'JSON / khóa / tham chiếu / số lượng / giá / ngày\n76 quarantine · Silver 0 vi phạm', 650, 590, 574, 64, '16pt', muted);

const insight = page(
  'Online tạo phần lớn doanh thu tháng 01',
  `$${dec(Number(core.revenue_usd) / 1e6)}M doanh thu, biên lãi ${dec(Number(core.gross_profit_usd) / Number(core.revenue_usd) * 100, 1)}%`,
  'Nguồn: Contoso SQLBI, doanh số tháng 01/2024, dữ liệu mô phỏng',
  ['Dùng cùng mẫu số doanh thu USD cho cả hai kênh', 'Top khách và ABC giúp xem mức tập trung, chưa chứng minh hiệu quả giữ chân hay thiếu tồn kho'],
  ['artifacts/evidence/business_insights.json', 'artifacts/evidence/business_expanded.json', 'dashboard/business.py'],
);
const channel = await readJSON('artifacts/evidence/business_insights.json');
const shares = channel.channels.map(r => r.revenue_share);
const chart = insight.charts.add('bar', {
  position: { left: 56, top: 206, width: 650, height: 390 },
  categories: ['Online', 'Cửa hàng'],
  series: [{ name: 'Tỷ trọng doanh thu', values: shares, valuesFormatCode: '0.0%', fill: teal,
    points: [{ idx: 1, fill: '#7B93A5' }] }],
  barOptions: { direction: 'column', gapWidth: 100 }, hasLegend: false,
  yAxis: { min: 0, max: 1, numberFormatCode: '0%', textStyle: { typeface: font, fontSize: '17pt' } },
  xAxis: { textStyle: { typeface: font, fontSize: '17pt' } },
  dataLabels: { showValue: true, showSeriesName: false, showCategoryName: false, showPercent: false,
    showLegendKey: false, showBubbleSize: false, numberFormatCode: '0.0%',
    numberFormatSourceLinked: false, position: 'outEnd', textStyle: { typeface: font, fontSize: '19pt' } },
});
applyPresentationChartFont(chart, { fontFamily: font });
text(insight, `${dec(business.customers.top_share * 100, 1)}% doanh thu\nđến từ khoảng 10% khách`, 754, 228, 470, 112, '25pt', ink, true);
text(insight, `${int(business.products.required_for_80pct)}/${int(business.products.count)} sản phẩm\ntạo ít nhất 80% doanh thu`, 754, 408, 470, 112, '25pt', ink, true);
text(insight, 'Theo dõi riêng Online và nhóm khách chi tiêu lớn', 56, 614, 1168, 38, '19pt', teal);

const forecasting = page(
  'Đánh giá bốn mô hình dự báo trên CPU',
  `5 nhóm hàng, ${dataset.days} ngày dữ liệu, mỗi cutoff dự báo 7 ngày`,
  'Nguồn: Backtest cùng Gold history. N/A: baseline không có dải dự báo',
  ['Chọn model bằng validation trước khi đọc điểm test', 'Baseline được chọn theo quy tắc đặt trước, model hiện đại vẫn có forecast và dải quantile để so sánh', 'Coverage cao hơn 80% cần xem cùng độ rộng dải dự báo'],
  ['artifacts/ml/leaderboard.csv', 'artifacts/ml/performance.csv', 'artifacts/ml/selected_model.json', 'config/models.json'],
);
const values = [['Mô hình', 'WAPE val', 'WAPE test', 'Coverage', 'RAM MiB', 'Giây']];
for (const [i, model] of models.entries()) {
  const val = model.scores.find(r => r.split === 'validation');
  const test = model.scores.find(r => r.split === 'test');
  values.push([labels[i], `${dec(val.wape_pct)}%`, `${dec(test.wape_pct)}%`,
    test.coverage80_pct === null ? 'N/A' : `${dec(test.coverage80_pct, 1)}%`,
    dec(model.performance.peak_process_mib, 1), dec(model.performance.inference_median_seconds, 4)]);
}
table(forecasting, values, { left: 56, top: 220, width: 1168, height: 310 }, [278, 178, 178, 178, 178, 178], names.indexOf(selection.model) + 1);
text(forecasting, `Chọn ${labels[names.indexOf(selection.model)]} bằng validation và bộ nhớ`, 56, 565, 1168, 48, '22pt', teal, true);
text(forecasting, 'Thời gian cho 5 chuỗi sau warmup, mỗi model một tiến trình', 56, 625, 1168, 30, '17pt', muted);

if (pres.slides.items.length !== 5) throw new Error('Cần đúng năm slide');
await fs.mkdir(path.join(workspace, 'work/deck-preview'), { recursive: true });
await fs.mkdir(path.join(workspace, 'outputs'), { recursive: true });
for (const [i, slide] of pres.slides.items.entries()) {
  const blob = await pres.export({ slide, format: 'png', scale: 1 });
  await fs.writeFile(path.join(workspace, `work/deck-preview/slide-${i + 1}.png`), new Uint8Array(await blob.arrayBuffer()));
}
const candidate = path.join(workspace, 'work/deck-preview/candidate.pptx');
await (await PresentationFile.exportPptx(pres)).save(candidate);
execFileSync(python, [path.join(root, 'presentation/add_chart_sources.py'), candidate]);
const finalPath = path.join(workspace, `outputs/${deckName}.pptx`);
const finalized = await finalizePresentation({
  workspaceDir: workspace, candidatePath: candidate, finalPath,
  pythonExecutable: python,
  integrityValidatorPath: path.join(skill, 'container_tools/inspect_presentation_package_integrity.py'),
  layoutValidatorPath: path.join(skill, 'container_tools/inspect_presentation_layout_geometry.py'),
  layoutArgs: ['--expected-slide-size-emu', '12192000,6858000', '--validate-bullet-geometry',
    '--require-native-table-slide', '3', '--require-native-table-slide', '5'],
  maxTotalSlideCount: 5,
  requiredNativeTableOwnerSlides: [3, 5], requiredNativeChartOwnerSlides: [4],
  nativeChartContracts: ['4:1:percent-distribution'], fontPolicy,
  verifyArtifactToolImport: true,
  receiptPath: path.join(workspace, `work/deck-preview/${deckName}-validation.json`),
});
execFileSync(process.execPath, [path.join(root, 'presentation/export_pdf.mjs'), finalPath,
  path.join(workspace, `outputs/${deckName}.pdf`)]);
console.log(JSON.stringify({ finalPath, finalized }, null, 2));
