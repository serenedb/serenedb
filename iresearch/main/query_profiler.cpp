////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/main/query_profiler.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>
#include <absl/strings/str_replace.h>
#include <absl/strings/str_split.h>

#include <fstream>
#include <mutex>
#include <utility>

#include "iresearch/common/enums/metric_type.hpp"
#include "iresearch/common/json_document.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/printer.hpp"
#include "iresearch/common/render_tree.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/common/tree_renderer.hpp"
#include "iresearch/common/tree_renderer/base_tree_renderer.hpp"
#include "iresearch/common/tree_renderer/text_tree_renderer.hpp"
#include "iresearch/execution/operator/helper/physical_execute.hpp"
#include "iresearch/execution/operator/scan/physical_column_data_scan.hpp"
#include "iresearch/execution/operator/scan/physical_table_scan.hpp"
#include "iresearch/execution/physical_operator.hpp"
#include "iresearch/httpfs/file_system.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/profiler/gathered_metrics.hpp"
#include "iresearch/main/profiler/profiling_utils.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/storage/buffer/buffer_pool.hpp"
#include "iresearch/storage/buffer_manager.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

void QueryProfileResult::AddValue(std::string_view k, Value val) {
  D_ASSERT(kind == QueryProfileResultKind::OBJECT);
  auto child = std::make_unique<QueryProfileResult>();
  child->kind = QueryProfileResultKind::VALUE;
  child->key = k;
  child->value = std::move(val);
  children.push_back(std::move(child));
}

QueryProfileResult& QueryProfileResult::AddObject(std::string_view k) {
  D_ASSERT(kind == QueryProfileResultKind::OBJECT);
  auto child = std::make_unique<QueryProfileResult>();
  child->kind = QueryProfileResultKind::OBJECT;
  child->key = k;
  auto& ref = *child;
  children.push_back(std::move(child));
  return ref;
}

QueryProfileResult& QueryProfileResult::AddList(std::string_view k) {
  D_ASSERT(kind == QueryProfileResultKind::OBJECT);
  auto child = std::make_unique<QueryProfileResult>();
  child->kind = QueryProfileResultKind::LIST;
  child->key = k;
  auto& ref = *child;
  children.push_back(std::move(child));
  return ref;
}

QueryProfileResult& QueryProfileResult::AppendObject() {
  D_ASSERT(kind == QueryProfileResultKind::LIST);
  auto child = std::make_unique<QueryProfileResult>();
  child->kind = QueryProfileResultKind::OBJECT;
  auto& ref = *child;
  children.push_back(std::move(child));
  return ref;
}

QueryProfiler::QueryProfiler(ClientContext& context_p)
  : context(context_p),
    running(false),
    query_requires_profiling(false),
    is_explain_analyze(false),
    metrics_finalized(false) {}

bool QueryProfiler::IsEnabled() const {
  return is_explain_analyze ||
         (query_running ? profiles_query : context.config.enable_profiler);
}

std::unique_ptr<TreeRenderer> QueryProfiler::CreateProfiler(
  const std::string& name) const {
  return TreeRenderer::CreateRenderer(context, name);
}

std::unique_ptr<TreeRenderer> QueryProfiler::GetRenderer(
  const ProfilerPrintFormat& format) const {
  if (format == ProfilerPrintFormat::Default()) {
    // use the configured default profiler format; "no_output" still renders as
    // a query tree when explicitly asked for output (e.g. EXPLAIN ANALYZE), so
    // fall back to it here
    auto name = context.config.profiler_print_format;
    return CreateProfiler(name == "no_output" ? "query_tree" : name);
  }
  // resolve the explain format name (text/json/html/...) and create the
  // matching renderer
  return CreateProfiler(format.ToString());
}

bool QueryProfiler::PrintOptimizerOutput() const {
  if (metrics) {
    return metrics->MetricIsTracked("optimizer.join_order");
  }
  // Fall back to checking tracked_metrics patterns directly
  auto& config = context.config;
  for (const auto& pattern : config.tracked_metrics) {
    if (pattern == "*" || absl::StartsWith(pattern, "optimizer")) {
      return true;
    }
  }
  return false;
}

std::string QueryProfiler::GetSaveLocation() const {
  return is_explain_analyze ? std::string()
                            : context.config.profiler_save_location;
}

QueryProfiler& QueryProfiler::Get(ClientContext& context) {
  return *context.profiler;
}

void QueryProfiler::Start(std::string_view query) {
  Reset();
  running = true;
  query_metrics.query_sql = query;
  query_metrics.latency_timer =
    std::make_unique<MetricsTimer>(StartTimer<MetricQueryTotalTime>());
}

void QueryProfiler::Reset() {
  tree_map.clear();
  root = nullptr;
  metrics.reset();
  running = false;
  query_metrics.Reset();
  result_tree.reset();
  metrics_finalized = false;
}

void QueryProfiler::StartQuery(std::string_view query,
                               bool is_explain_analyze_p,
                               bool start_at_optimizer) {
  absl::MutexLock guard(lock);
  query_running = true;
  profiles_query = context.config.enable_profiler;
  // Always reset byte counters at the start of each query so the progress bar
  // shows per-query values
  query_metrics.bytes_read = 0;
  query_metrics.bytes_written = 0;
  if (is_explain_analyze_p) {
    StartExplainAnalyze();
  }
  if (!IsEnabled()) {
    return;
  }
  if (start_at_optimizer && !PrintOptimizerOutput()) {
    // This is the StartQuery call before the optimizer, but we don't have to
    // print optimizer output
    return;
  }
  if (running) {
    // Called while already running: this happens when statement setup follows
    // parser timing, or when we print optimizer output.
    // D_ASSERT(PrintOptimizerOutput());
    query_metrics.query_sql = query;
    return;
  }
  Start(query);
}
void QueryProfiler::AddParserTime(const Profiler& parser_timer) {
  if (!running || !IsEnabled()) {
    return;
  }
  auto parser_time_ns = parser_timer.ElapsedNanos();
  if (!parser_time_ns) {
    return;
  }
  query_metrics.UpdateMetric(MetricParserTotalTime::Name, parser_time_ns);
}

bool QueryProfiler::OperatorRequiresProfiling(
  const PhysicalOperatorType op_type) {
  const auto& config = context.config;
  if (config.profiling_coverage == ProfilingCoverage::ALL) {
    return true;
  }

  switch (op_type) {
    case PhysicalOperatorType::ORDER_BY:
    case PhysicalOperatorType::RESERVOIR_SAMPLE:
    case PhysicalOperatorType::STREAMING_SAMPLE:
    case PhysicalOperatorType::LIMIT:
    case PhysicalOperatorType::LIMIT_PERCENT:
    case PhysicalOperatorType::STREAMING_LIMIT:
    case PhysicalOperatorType::TOP_N:
    case PhysicalOperatorType::WINDOW:
    case PhysicalOperatorType::UNNEST:
    case PhysicalOperatorType::UNGROUPED_AGGREGATE:
    case PhysicalOperatorType::HASH_GROUP_BY:
    case PhysicalOperatorType::FILTER:
    case PhysicalOperatorType::PROJECTION:
    case PhysicalOperatorType::COPY_TO_FILE:
    case PhysicalOperatorType::TABLE_SCAN:
    case PhysicalOperatorType::CHUNK_SCAN:
    case PhysicalOperatorType::DELIM_SCAN:
    case PhysicalOperatorType::EXPRESSION_SCAN:
    case PhysicalOperatorType::BLOCKWISE_NL_JOIN:
    case PhysicalOperatorType::NESTED_LOOP_JOIN:
    case PhysicalOperatorType::HASH_JOIN:
    case PhysicalOperatorType::CROSS_PRODUCT:
    case PhysicalOperatorType::PIECEWISE_MERGE_JOIN:
    case PhysicalOperatorType::IE_JOIN:
    case PhysicalOperatorType::LEFT_DELIM_JOIN:
    case PhysicalOperatorType::RIGHT_DELIM_JOIN:
    case PhysicalOperatorType::UNION:
    case PhysicalOperatorType::CTE:
    case PhysicalOperatorType::CTE_SCAN:
    case PhysicalOperatorType::RECURSIVE_CTE:
    case PhysicalOperatorType::RECURSIVE_KEY_CTE:
    case PhysicalOperatorType::RECURSIVE_KEY_JOIN:
    case PhysicalOperatorType::EMPTY_RESULT:
    case PhysicalOperatorType::EXTENSION:
      return true;
    default:
      return false;
  }
}

void QueryProfiler::StartExplainAnalyze() { is_explain_analyze = true; }

void QueryProfiler::EndQuery() {
  std::unique_lock<absl::Mutex> guard(lock);
  query_running = false;
  if (!running) {
    return;
  }
  if (!IsEnabled()) {
    Reset();
    return;
  }

  FinalizeMetricsInternal();
  running = false;
  bool emit_output = false;

  // Print or output the query profiling after query termination.
  // EXPLAIN ANALYZE output is not written by the profiler, and the "no_output"
  // format emits no output.
  if (!is_explain_analyze &&
      context.config.profiler_print_format != "no_output") {
    emit_output = true;
  }

  is_explain_analyze = false;

  // To log is inexpensive, whether to log or not depends on whether logging is
  // active
  ToLogInternal();

  guard.unlock();

  if (emit_output) {
    auto save_location = GetSaveLocation();
    if (save_location.empty()) {
      // print directly through the renderer's print sink
      auto renderer = GetRenderer();
      PrintProfilerOutput(renderer.get());
      Printer::Print("\n");
    } else {
      std::string tree = ToString();
      WriteToFile(save_location.c_str(), tree);
    }
  }
}

void QueryProfiler::FinalizeMetrics() {
  absl::MutexLock guard(lock);
  FinalizeMetricsInternal();
}

void QueryProfiler::TrackBytesRead(const idx_t amount, const idx_t elapsed_us) {
  query_metrics.UpdateBytesRead(amount, elapsed_us);
}

void QueryProfiler::TrackBytesWritten(const idx_t amount,
                                      const idx_t elapsed_us) {
  query_metrics.UpdateBytesWritten(amount, elapsed_us);
}

void QueryProfiler::TrackBytesSpilled(const idx_t amount) {
  query_metrics.UpdateBytesSpilled(amount);
}

void QueryProfiler::TrackTotalMemoryAllocated(const idx_t amount) {
  query_metrics.UpdateTotalMemoryAllocated(amount);
}

bool QueryProfiler::MetricIsTracked(std::string_view key) const {
  if (!IsEnabled() || !metrics) {
    return false;
  }
  return metrics->MetricIsTracked(key);
}

idx_t QueryProfiler::GetBytesRead() const {
  return query_metrics.GetBytesRead();
}

idx_t QueryProfiler::GetBytesWritten() const {
  return query_metrics.GetBytesWritten();
}

MetricsTimer QueryProfiler::StartTimerInternal(std::string key) {
  return MetricsTimer(query_metrics, std::move(key), IsEnabled());
}

std::string QueryProfiler::ToString(const ProfilerPrintFormat& format) const {
  auto renderer = GetRenderer(format);
  return RenderProfilerOutput(renderer.get());
}

//! Strip a leading EXPLAIN [ANALYZE] [(...)] wrapper so only the underlying
//! query remains.
static std::string StripExplainPrefix(const std::string& sql) {
  auto is_space = [](char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
  };
  idx_t start = 0;
  while (start < sql.size() && is_space(sql[start])) {
    start++;
  }
  std::string rest = sql.substr(start);
  if (!absl::StartsWith(absl::AsciiStrToUpper(rest), "EXPLAIN")) {
    return sql;
  }
  idx_t pos = 7;  // past "EXPLAIN"
  while (pos < rest.size() && is_space(rest[pos])) {
    pos++;
  }
  if (absl::StartsWith(absl::AsciiStrToUpper(rest.substr(pos)), "ANALYZE")) {
    pos += 7;
    while (pos < rest.size() && is_space(rest[pos])) {
      pos++;
    }
  }
  if (pos < rest.size() && rest[pos] == '(') {
    idx_t depth = 0;
    while (pos < rest.size()) {
      char c = rest[pos++];
      if (c == '(') {
        depth++;
      } else if (c == ')' && --depth == 0) {
        break;
      }
    }
    while (pos < rest.size() && is_space(rest[pos])) {
      pos++;
    }
  }
  return rest.substr(pos);
}

std::string QueryProfiler::GetQuerySQL() const {
  auto sql = StripExplainPrefix(query_metrics.query_sql);
  return sql.empty() ? query_metrics.query_sql : sql;
}

std::string QueryProfiler::RenderProfile(const std::string& format) const {
  auto renderer = CreateProfiler(format);
  if (!renderer) {
    return std::string();
  }
  StringTreeRenderer ss;
  renderer->RenderProfiler(*this, ss);
  renderer->Finish();
  return ss.str();
}

std::string QueryProfiler::RenderProfilerOutput(
  optional_ptr<TreeRenderer> renderer) const {
  if (!renderer) {
    // "no_output" format: nothing is rendered, enabled or not
    return "";
  }
  if (!IsEnabled()) {
    return renderer->RenderProfilerDisabled();
  }
  StringTreeRenderer ss;
  renderer->RenderProfiler(*this, ss);
  renderer->Finish();
  return ss.str();
}

void QueryProfiler::PrintProfilerOutput(
  optional_ptr<TreeRenderer> renderer) const {
  if (!renderer) {
    // "no_output" format: nothing is rendered, enabled or not
    return;
  }
  // only created now that we are actually printing
  auto sink = renderer->GetPrintRenderer();
  if (!IsEnabled()) {
    *sink << renderer->RenderProfilerDisabled();
    return;
  }
  renderer->RenderProfiler(*this, *sink);
  renderer->Finish();
}

void QueryProfiler::RenderProfilingNodeTree(TreeRenderer& renderer,
                                            BaseTreeRenderer& ss) const {
  absl::MutexLock guard(lock);
  // checking the tree to ensure the query is really empty
  // the query string is empty when a logical plan is deserialized
  if (query_metrics.query_sql.empty() || !root) {
    return;
  }
  renderer.Render(*root, ss);
}

OperatorProfiler::OperatorProfiler(ClientContext& context) : context(context) {
  enabled = QueryProfiler::Get(context).IsEnabled();
}

void OperatorProfiler::StartOperator(
  optional_ptr<const PhysicalOperator> phys_op) {
  if (!enabled) {
    return;
  }
  if (active_operator) {
    throw InternalException(
      "OperatorProfiler: Attempting to call StartOperator while another "
      "operator is active");
  }
  active_operator = phys_op;

  if (!OperatorMetricsIsInitialized(*active_operator)) {
    // first time calling into this operator - fetch the info
    auto& info = GetOperatorMetrics(*active_operator);
    info.SetExtraInfo(active_operator->ParamsToValue());
  }

  // Start the timing of the current operator.
  op.Start();
}

void OperatorMetrics::GatherMetrics(ClientContext& context, double elapsed_time,
                                    optional_ptr<DataChunk> chunk) {
  time += elapsed_time;
  if (chunk) {
    elements_returned += chunk->size();
    intermediate_size_bytes += LossyNumericCast<idx_t>(chunk->GetDataSize());
  }
  auto& buffer_manager = BufferManager::GetBufferManager(context);
  auto used_memory = buffer_manager.GetBufferPool().GetUsedMemory(false);
  if (used_memory > system_peak_buffer_manager_memory) {
    system_peak_buffer_manager_memory = used_memory;
  }
  auto used_swap = buffer_manager.GetUsedSwap();
  if (used_swap > system_peak_temp_directory_size) {
    system_peak_temp_directory_size = used_swap;
  }
}

void OperatorMetrics::MergeInternal(const OperatorMetrics& other) {
  time += other.time;
  elements_returned += other.elements_returned;
  intermediate_size_bytes += other.intermediate_size_bytes;
  rows_scanned += other.rows_scanned;
  row_groups_scanned += other.row_groups_scanned;
  if (other.system_peak_buffer_manager_memory >
      system_peak_buffer_manager_memory) {
    system_peak_buffer_manager_memory = other.system_peak_buffer_manager_memory;
  }
  if (other.system_peak_temp_directory_size > system_peak_temp_directory_size) {
    system_peak_temp_directory_size = other.system_peak_temp_directory_size;
  }
}

void OperatorMetrics::Accumulate(const OperatorMetrics& other) {
  MergeInternal(other);
  total_row_groups_to_scan += other.total_row_groups_to_scan;
}

void OperatorMetrics::Merge(const OperatorMetrics& other) {
  MergeInternal(other);
  total_row_groups_to_scan =
    std::max<idx_t>(total_row_groups_to_scan, other.total_row_groups_to_scan);
  if (other.final_extra_info_version > final_extra_info_version) {
    final_extra_info = other.final_extra_info;
    final_extra_info_version = other.final_extra_info_version;
  }
}

void OperatorProfiler::EndOperator(optional_ptr<DataChunk> chunk) {
  if (!enabled) {
    return;
  }
  if (!active_operator) {
    throw InternalException(
      "OperatorProfiler: Attempting to call EndOperator while no operator is "
      "active");
  }

  auto& info = GetOperatorMetrics(*active_operator);
  op.End();
  info.GatherMetrics(context, op.Elapsed(), chunk);
  active_operator = nullptr;
}

void OperatorProfiler::FinishSource(GlobalSourceState& gstate,
                                    LocalSourceState& lstate) {
  if (!enabled) {
    return;
  }
  if (!active_operator) {
    throw InternalException(
      "OperatorProfiler: Attempting to call FinishSource while no operator is "
      "active");
  }
  FinishSource(*active_operator, gstate, lstate);
}

void OperatorProfiler::FinishSource(const PhysicalOperator& phys_op,
                                    GlobalSourceState& gstate,
                                    LocalSourceState& lstate) {
  if (phys_op.type == PhysicalOperatorType::TABLE_SCAN) {
    const auto& table_scan = downCast<PhysicalTableScan>(phys_op);
    auto& scan_metrics = GetOperatorMetrics(phys_op);
    table_scan.GetMetrics(context, gstate, lstate, scan_metrics);
  }
}

bool OperatorProfiler::OperatorMetricsIsInitialized(
  const PhysicalOperator& phys_op) {
  auto entry = operator_metrics.find(phys_op);
  return entry != operator_metrics.end();
}

OperatorMetrics& OperatorProfiler::GetOperatorMetrics(
  const PhysicalOperator& phys_op) {
  auto entry = operator_metrics.find(phys_op);
  if (entry != operator_metrics.end()) {
    return entry->second;
  }

  // Add a new entry.
  operator_metrics[phys_op] = OperatorMetrics();
  return operator_metrics[phys_op];
}

void OperatorProfiler::Flush(const PhysicalOperator& phys_op) {
  auto entry = operator_metrics.find(phys_op);
  if (entry == operator_metrics.end()) {
    return;
  }

  auto& info = entry->second;
  if (info.name.empty()) {
    info.name = magic_enum::enum_name(phys_op.type);
  }
}

void QueryProfiler::Flush(OperatorProfiler& profiler) {
  if (!profiler.IsEnabled()) {
    return;
  }
  absl::MutexLock guard(lock);
  if (!IsEnabled() || !running) {
    return;
  }
  for (auto& node : profiler.operator_metrics) {
    auto& op = node.first.get();
    auto entry = tree_map.find(op);
    // all profiled operators should be registered in the tree
    D_ASSERT(entry != tree_map.end());
    if (entry == tree_map.end()) {
      continue;
    }
    auto& tree_node = entry->second.get();
    auto& info = tree_node.GetOperatorMetrics();
    info.Merge(node.second);
    // Update extra_info from the per-thread metrics: these are set during
    // execution (StartOperator), so they capture runtime values like dynamic
    // filters that aren't known at plan-creation time.
    if (!node.second.GetExtraInfo().empty()) {
      info.SetExtraInfo(node.second.GetExtraInfo());
    }

    if (node.second.system_peak_buffer_manager_memory >
        query_metrics.system_peak_buffer_memory) {
      query_metrics.system_peak_buffer_memory =
        node.second.system_peak_buffer_manager_memory;
    }
    if (node.second.system_peak_temp_directory_size >
        query_metrics.system_peak_temp_dir_size) {
      query_metrics.system_peak_temp_dir_size =
        node.second.system_peak_temp_directory_size;
    }
    node.second.ResetMetrics();
  }
}

void QueryProfiler::SetBlockedTime(const double& blocked_thread_time) {
  absl::MutexLock guard(lock);
  if (!IsEnabled() || !running) {
    return;
  }

  query_metrics.blocked_thread_time = blocked_thread_time;
}

void QueryProfiler::SetStreamingPeakBufferSize(idx_t peak_bytes) {
  absl::MutexLock guard(lock);
  if (!IsEnabled() || !running) {
    return;
  }
  query_metrics.system_peak_streaming_buffer_size = peak_bytes;
}

std::string QueryProfiler::DrawPadded(std::string_view str, idx_t width) {
  if (str.size() > width) {
    return std::string(str.substr(0, width));
  } else {
    width -= str.size();
    auto half_spaces = width / 2;
    auto extra_left_space = NumericCast<idx_t>(width % 2 != 0 ? 1 : 0);
    return absl::StrCat(std::string(half_spaces + extra_left_space, ' '), str,
                        std::string(half_spaces, ' '));
  }
}

static std::string RenderTiming(double timing) {
  if (timing >= 1) {
    return absl::StrFormat("%.2fs", timing);
  }
  if (timing >= 0.1) {
    return absl::StrFormat("%.3fs", timing);
  }
  return absl::StrFormat("%.4fs", timing);
}

void QueryProfiler::RenderQueryTree(BaseTreeRenderer& ss) const {
  absl::MutexLock guard(lock);

  // the query string is empty when a logical plan is deserialized
  if (query_metrics.query_sql.empty() && !root) {
    return;
  }

  if (const auto* http = context.http_state.TryGet()) {
    std::string http_info;
    http->WriteProfilingInformation(&http_info);
    ss << http_info;
  }

  // "deterministic" renderer setting: zero out non-deterministic values
  // (timing, IO bytes) so EXPLAIN ANALYZE output is byte-stable in tests.
  auto& render_settings = context.config.profiling_renderer_settings;
  auto det_entry = render_settings.find("deterministic");
  bool deterministic =
    det_entry != render_settings.end() &&
    det_entry->second.DefaultCastAs(LogicalType::BOOLEAN).GetValue<bool>();

  // summary box, styled to match the operator boxes (rounded corners, title in
  // the top border)
  const std::string title = "Summary";
  std::vector<std::pair<std::string, std::string>> rows;
  rows.emplace_back("Total Time: ",
                    deterministic
                      ? RenderTiming(0.0)
                      : RenderTiming(query_metrics.GetStringMetricInSeconds(
                          "query.total_time")));
  auto bytes_read = query_metrics.GetBytesRead();
  if (!deterministic && bytes_read > 0) {
    rows.emplace_back("Data Read: ",
                      StringUtil::BytesToHumanReadableString(bytes_read, 1000));
  }
  auto bytes_written = query_metrics.GetBytesWritten();
  if (!deterministic && bytes_written > 0) {
    rows.emplace_back("Data Written: ", StringUtil::BytesToHumanReadableString(
                                          bytes_written, 1000));
  }
  idx_t content_width = title.size() + 2;
  for (auto& row : rows) {
    content_width =
      std::max<idx_t>(content_width, row.first.size() + row.second.size());
  }
  idx_t box_width = content_width + 4;
  // top border: ╭─ Summary ─╮
  ss << "╭─ ";
  ss.Render(title, TreeRenderType::HEADER);
  ss << absl::StrCat(" ", StringUtil::Repeat("─", box_width - 5 - title.size()),
                     "╮\n");
  // content rows with the values right-aligned (pad between the key and the
  // value)
  for (auto& row : rows) {
    idx_t row_width = row.first.size() + row.second.size();
    ss << "│ ";
    ss.Render(row.first, TreeRenderType::KEY);
    ss << std::string(content_width - row_width, ' ');
    ss.Render(row.second, TreeRenderType::VALUE);
    ss << " │\n";
  }
  // bottom border
  ss << absl::StrCat("╰", StringUtil::Repeat("─", box_width - 2), "╯\n");
  // render the main operator tree
  if (root) {
    Render(*root, ss);
  }
}

Value QueryProfiler::JSONSanitize(const Value& input) {
  D_ASSERT(input.type().id() == LogicalTypeId::MAP);

  InsertionOrderPreservingMap<std::string> result;
  for (auto& child : MapValue::GetChildren(input)) {
    auto& struct_children = StructValue::GetChildren(child);
    auto key = struct_children[0].GetValue<std::string>();

    if (absl::StartsWith(key, "__")) {
      absl::StrReplaceAll({{"__", ""}}, &key);
      absl::StrReplaceAll({{"_", " "}}, &key);
      key = StringUtil::Title(key);
    }
    result[key] = struct_children[1].GetValue<std::string>();
  }
  return Value::MAP(result);
}

std::string QueryProfiler::JSONSanitize(std::string_view text) {
  return JSONStringWriter::EscapedString(text, false);
}

profiler_metrics_t OperatorMetrics::GetMetrics(
  const GatheredMetrics& info) const {
  profiler_metrics_t result;
  if (info.MetricIsTracked<MetricOperatorType>()) {
    result["type"] = Value(magic_enum::enum_name(operator_type));
  }
  if (info.MetricIsTracked<MetricOperatorTiming>()) {
    result["timing"] = Value::DOUBLE(time);
  }
  if (info.MetricIsTracked<MetricOperatorIntermediateRows>()) {
    result["intermediate_rows"] = Value::UBIGINT(elements_returned);
  }
  if (info.MetricIsTracked<MetricOperatorIntermediateSizeBytes>()) {
    result["intermediate_size_bytes"] = Value::UBIGINT(intermediate_size_bytes);
  }
  if (info.MetricIsTracked<MetricOperatorRowsScanned>() &&
      operator_type == PhysicalOperatorType::TABLE_SCAN) {
    result["rows_scanned"] = Value::UBIGINT(rows_scanned);
  }
  if (info.MetricIsTracked<MetricOperatorRowGroupsScanned>() &&
      operator_type == PhysicalOperatorType::TABLE_SCAN) {
    result["row_groups_scanned"] = Value::UBIGINT(row_groups_scanned);
  }
  if (info.MetricIsTracked<MetricOperatorTotalRowGroupsToScan>() &&
      operator_type == PhysicalOperatorType::TABLE_SCAN) {
    result["total_row_groups_to_scan"] =
      Value::UBIGINT(total_row_groups_to_scan);
  }
  if (info.MetricIsTracked<MetricOperatorExtraInfo>()) {
    // structured values are flattened here: the metrics MAP schema is
    // MAP(VARCHAR, VARCHAR)
    InsertionOrderPreservingMap<std::string> flat_info;
    for (auto& entry : extra_info) {
      flat_info[entry.first] = entry.second.ToString();
    }
    result["extra_info"] = QueryProfiler::JSONSanitize(Value::MAP(flat_info));
  }
  return result;
}

static void ValueToJSON(JSONStringWriter& writer, const Value& val) {
  if (val.IsNull()) {
    writer.Null();
    return;
  }
  auto& type = val.type();
  if (type.id() == LogicalTypeId::MAP) {
    // MAP values (e.g. extra_info) become JSON objects; multiline string values
    // become arrays
    writer.StartObject();
    for (auto& child : MapValue::GetChildren(val)) {
      auto& kv = StructValue::GetChildren(child);
      auto k = kv[0].GetValue<std::string>();
      auto v = kv[1].GetValue<std::string>();
      writer.Key(k);
      std::vector<std::string_view> splits =
        absl::StrSplit(v, "\n", absl::SkipEmpty());
      if (splits.size() > 1) {
        writer.StartArray();
        for (auto& s : splits) {
          writer.String(s);
        }
        writer.EndArray();
      } else {
        writer.String(v);
      }
    }
    writer.EndObject();
    return;
  }
  if (type.IsIntegral()) {
    writer.UnsignedInteger(val.GetValue<uint64_t>());
    return;
  }
  if (type.IsNumeric()) {
    writer.Double(val.GetValue<double>());
    return;
  }
  writer.String(val.GetValue<std::string>());
}

static void QueryProfileResultToJSON(JSONStringWriter& writer,
                                     const QueryProfileResult& node) {
  switch (node.kind) {
    case QueryProfileResultKind::VALUE:
      ValueToJSON(writer, node.value);
      return;
    case QueryProfileResultKind::LIST: {
      writer.StartArray();
      for (auto& child : node.children) {
        QueryProfileResultToJSON(writer, *child);
      }
      writer.EndArray();
      return;
    }
    case QueryProfileResultKind::OBJECT: {
      writer.StartObject();
      // Sort children alphabetically by key for deterministic output
      std::vector<std::reference_wrapper<const QueryProfileResult>>
        sorted_children;
      sorted_children.reserve(node.children.size());
      for (auto& child : node.children) {
        sorted_children.push_back(*child);
      }
      absl::c_sort(sorted_children, [](const QueryProfileResult& a,
                                       const QueryProfileResult& b) {
        if (a.IsNested() != b.IsNested()) {
          return !a.IsNested();
        }
        return a.key < b.key;
      });
      for (const QueryProfileResult& child : sorted_children) {
        D_ASSERT(!child.key.empty());
        writer.Key(child.key);
        QueryProfileResultToJSON(writer, child);
      }
      writer.EndObject();
      return;
    }
    default:
      throw InternalException("Unknown QueryProfileResultKind");
  }
}

void QueryProfiler::ToLogInternal() const {
  if (!root) {
    return;
  }
  metrics->WriteMetricsToLog(context);
}

static void OperatorToResultTree(const GatheredMetrics& settings,
                                 ProfilingNode& node,
                                 QueryProfileResult& result) {
  auto operator_metrics = node.GetOperatorMetrics().GetMetrics(settings);
  for (auto& entry : operator_metrics) {
    result.AddValue(entry.first, std::move(entry.second));
  }
  if (node.GetChildCount() > 0) {
    auto& children_list = result.AddList("children");
    for (idx_t i = 0; i < node.GetChildCount(); i++) {
      auto& child_result = children_list.AppendObject();
      OperatorToResultTree(settings, *node.GetChild(i), child_result);
    }
  }
}

std::unique_ptr<QueryProfileResult> QueryProfiler::ToResultTree() const {
  auto result = std::make_unique<QueryProfileResult>();
  if (!root) {
    result->AddValue(
      "result", Value(query_metrics.query_sql.empty() ? "empty" : "error"));
    return result;
  }
  metrics->MetricsToProfileResult(*result);
  if (metrics->AnyOperatorMetricTracked()) {
    auto& op_list = result->AddList("operator");
    auto& op_node = op_list.AppendObject();
    OperatorToResultTree(*metrics, *root, op_node);
  }
  return result;
}

bool QueryProfiler::HasRoot() const { return root != nullptr; }

std::string QueryProfiler::ToJSON() const {
  absl::MutexLock guard(lock);
  JSONStringWriter writer(JSONWriteFlags::ALLOW_INF_AND_NAN |
                          JSONWriteFlags::PRETTY);
  auto result = ToResultTree();
  QueryProfileResultToJSON(writer, *result);
  return writer.ToString();
}

void QueryProfiler::WriteToFile(const char* path, std::string& info) const {
  auto flags =
    FileOpenFlags::FILE_FLAGS_WRITE | FileOpenFlags::FILE_FLAGS_FILE_CREATE_NEW;
  auto file = irs::Runtime::Get().Files().OpenFile(path, flags);
  if (!file) {
    throw IOException(
      "Could not open the profiling output file \"%s\" for writing", path);
  }
  file->Write((void*)info.c_str(), info.size());
  file->Close();
}

std::unique_ptr<ProfilingNode> QueryProfiler::CreateTree(
  const PhysicalOperator& root_p, const idx_t depth) {
  if (root_p.type == PhysicalOperatorType::EXECUTE) {
    const auto& execute = downCast<PhysicalExecute>(root_p);
    query_requires_profiling |=
      execute.prepared->statement_type == StatementType::SELECT_STATEMENT;
    return CreateTree(execute.plan, depth);
  }
  if (OperatorRequiresProfiling(root_p.type)) {
    query_requires_profiling = true;
  }

  auto node = std::make_unique<ProfilingNode>();
  auto& info = node->GetOperatorMetrics();
  node->depth = depth;

  info.name = magic_enum::enum_name(root_p.type);
  info.operator_type = root_p.type;
  auto params = root_p.ParamsToValue();
  info.SetExtraInfo(std::move(params));

  tree_map.insert(
    std::make_pair(std::reference_wrapper<const PhysicalOperator>(root_p),
                   std::reference_wrapper<ProfilingNode>(*node)));
  if (root_p.type == PhysicalOperatorType::CTE_SCAN) {
    auto& cte_scan = downCast<PhysicalColumnDataScan>(root_p);
    if (cte_scan.cte_source) {
      tree_map.insert(std::make_pair(
        std::reference_wrapper<const PhysicalOperator>(*cte_scan.cte_source),
        std::reference_wrapper<ProfilingNode>(*node)));
    }
  }
  auto children = root_p.GetChildren();
  for (auto& child : children) {
    auto child_node = CreateTree(child.get(), depth + 1);
    node->AddChild(std::move(child_node));
  }
  return node;
}

void QueryProfiler::Initialize(const PhysicalOperator& root_op) {
  absl::MutexLock guard(lock);
  if (!IsEnabled() || !running) {
    return;
  }
  query_requires_profiling =
    is_explain_analyze ||
    context.ActiveStatementType() == StatementType::SELECT_STATEMENT;
  root = CreateTree(root_op, 0);
  if (!query_requires_profiling) {
    // query does not require profiling: disable profiling for this query
    running = false;
    tree_map.clear();
    root = nullptr;
  } else {
    auto& client_config = context.config;
    metrics = std::make_unique<GatheredMetrics>(client_config.tracked_metrics);
  }
}

void QueryProfiler::Render(const ProfilingNode& node,
                           BaseTreeRenderer& ss) const {
  TextTreeRenderer renderer;
  renderer.Configure(context.config.profiling_renderer_settings);
  renderer.Render(node, ss);
}

static void ApplyFinalExtraInfo(ProfilingNode& node) {
  auto& metrics = node.GetOperatorMetrics();
  if (auto final_info = std::move(metrics.final_extra_info)) {
    metrics.final_extra_info_version = 0;
    auto extra_info = metrics.GetExtraInfo();
    for (auto& entry : *final_info) {
      extra_info.erase(entry.first);
      if (!entry.second.empty()) {
        extra_info.insert(entry.first, entry.second);
      }
    }
    metrics.SetExtraInfo(std::move(extra_info));
  }
  for (idx_t i = 0; i < node.GetChildCount(); i++) {
    ApplyFinalExtraInfo(*node.GetChild(i));
  }
}

static void MergeOperatorMeasurements(ProfilingNode& root,
                                      OperatorMetrics& result) {
  // merge in this layer
  result.Accumulate(root.GetOperatorMetrics());
  // recurse into children
  for (idx_t i = 0; i < root.GetChildCount(); i++) {
    auto child = root.GetChild(i);
    MergeOperatorMeasurements(*child, result);
  }
}

static double SumSubtreeTime(ProfilingNode& node) {
  auto result = node.GetOperatorMetrics().time;
  for (idx_t i = 0; i < node.GetChildCount(); i++) {
    result += SumSubtreeTime(*node.GetChild(i));
  }
  return result;
}

//! Drop the operators of a secure view, keeping only the metrics that describe
//! the view as a whole: the time spent in it (accumulated over its operators)
//! and the rows it returned, which are observable regardless. The remaining
//! metrics of the operators inside the view are discarded rather than
//! accumulated, because their sum describes the contents of the view - how many
//! rows it processed internally, how much of the table it scanned. This runs
//! before any profiling output is produced, so every consumer (EXPLAIN ANALYZE
//! in any format, the profiling output, the query profile result) sees the
//! collapsed tree.
static bool CollapseSecureViews(ProfilingNode& node) {
  auto& metrics = node.GetOperatorMetrics();
  bool hides_estimate = false;
  if (metrics.operator_type == PhysicalOperatorType::SECURE_VIEW) {
    metrics.time = SumSubtreeTime(node);
    node.children.clear();
    hides_estimate = RenderTreeNode::HidesEstimate(metrics.GetExtraInfo());
  }
  for (idx_t i = 0; i < node.GetChildCount(); i++) {
    hides_estimate = CollapseSecureViews(*node.GetChild(i)) || hides_estimate;
  }
  if (hides_estimate) {
    auto extra_info = metrics.GetExtraInfo();
    extra_info.erase(RenderTreeNode::ESTIMATED_CARDINALITY);
    metrics.SetExtraInfo(std::move(extra_info));
  }
  return hides_estimate;
}

void QueryProfiler::FinalizeMetricsInternal() {
  if (metrics_finalized || !IsEnabled() || !metrics) {
    return;
  }
  if (query_metrics.latency_timer) {
    query_metrics.latency_timer->EndTimer();
  }
  if (root) {
    // collapse secure views first - the query-wide totals are sums over the
    // operator tree, so leaving the operators of the view in would expose how
    // much of the table behind it was scanned. The time of the view is
    // accumulated onto its boundary node, so the total CPU time still covers
    // the whole query.
    ApplyFinalExtraInfo(*root);
    CollapseSecureViews(*root);
    OperatorMetrics cumulative_metrics;
    MergeOperatorMeasurements(*root, cumulative_metrics);
    metrics->SetMetric<MetricQueryCPUTime>(cumulative_metrics.time);
    metrics->SetMetric<MetricQueryTotalIntermediateRows>(
      cumulative_metrics.elements_returned);
    metrics->SetMetric<MetricQueryTotalRowsScanned>(
      cumulative_metrics.rows_scanned);
    metrics->SetMetric<MetricQueryTotalIntermediateSizeBytes>(
      cumulative_metrics.intermediate_size_bytes);
    metrics->SetMetric<MetricQueryTotalRowGroupsScanned>(
      cumulative_metrics.row_groups_scanned);
    metrics->SetMetric<MetricQueryTotalRowGroupsToScan>(
      cumulative_metrics.total_row_groups_to_scan);
  }
  query_metrics.FinalizeMetrics(*metrics);
  metrics_finalized = true;
}

}  // namespace duckdb
