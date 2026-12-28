////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <deque>
#include <utility>
#include <vector>

#include "iresearch/runtime/profiling_coverage.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/utils/system/profiler.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/execution/expression/state.hpp"
#include "server/execution/operator.hpp"
#include "server/session/profiler/metric_type.hpp"
#include "server/session/profiler/print_format.hpp"
#include "server/session/profiler/profiling_node.hpp"
#include "server/session/profiler/profiling_utils.hpp"

namespace duckdb {

class BaseTreeRenderer;
class ClientContext;
class ExpressionExecutor;
class ProfilingNode;
class PhysicalOperator;
class TreeRenderer;
class SQLStatement;
struct MetricsTimer;
class OperatorProfiler;

//! A JSON-like recursive profiling value.
//! FIXME: this should at some point be replaced by a "Value" - but that's not
//! easily possible until our VARIANT Value is extended to be able to easily
//! hold arbitrary values
enum class QueryProfileResultKind {
  VALUE,
  LIST,
  OBJECT,
};

struct QueryProfileResult {
  QueryProfileResultKind kind = QueryProfileResultKind::OBJECT;
  //! Non-empty for children of an OBJECT node; empty for LIST items and the
  //! root
  std::string key;
  //! Valid when kind == VALUE
  Value value;
  //! Ordered children; valid when kind == LIST or OBJECT
  std::vector<std::unique_ptr<QueryProfileResult>> children;

  //! Add a named VALUE leaf to this OBJECT node
  void AddValue(std::string_view k, Value val);
  //! Add a named OBJECT child to this OBJECT node; returns the new child
  QueryProfileResult& AddObject(std::string_view k);
  //! Add a named LIST child to this OBJECT node; returns the new child
  QueryProfileResult& AddList(std::string_view k);
  //! Append an anonymous OBJECT item to this LIST node; returns the new item
  QueryProfileResult& AppendObject();
  //! Returns true if this node is a nested type (OBJECT or LIST)
  bool IsNested() const {
    return kind == QueryProfileResultKind::OBJECT ||
           kind == QueryProfileResultKind::LIST;
  }
};

//! QueryProfiler collects the profiling metrics of a query.
class QueryProfiler {
 public:
  using TreeMap = reference_map_t<const PhysicalOperator,
                                  std::reference_wrapper<ProfilingNode>>;

 public:
  explicit QueryProfiler(ClientContext& context);

 public:
  bool IsEnabled() const;
  //! Create the TreeRenderer for the given profiler format name (e.g. "json",
  //! "query_tree"). Returns nullptr for the "no_output" format, and throws if
  //! the format name is not recognized.
  std::unique_ptr<TreeRenderer> CreateProfiler(const std::string& name) const;
  //! Returns the renderer to use for the given ProfilerPrintFormat, taking the
  //! configured default format into account.
  std::unique_ptr<TreeRenderer> GetRenderer(
    const ProfilerPrintFormat& format = ProfilerPrintFormat::Default()) const;
  bool PrintOptimizerOutput() const;
  std::string GetSaveLocation() const;

  static QueryProfiler& Get(ClientContext& context);

  void Start(std::string_view query);
  void Reset();
  void StartQuery(std::string_view query, bool is_explain_analyze = false,
                  bool start_at_optimizer = false);
  void EndQuery();
  //! Finalize query metrics for output; safe to call multiple times.
  void FinalizeMetrics();

  //! Track bytes read and the time spent reading.
  void TrackBytesRead(idx_t amount, idx_t elapsed_us);
  //! Track bytes written and the time spent writing.
  void TrackBytesWritten(idx_t amount, idx_t elapsed_us);
  //! Track bytes spilled to the temporary directory (always tracked, even when
  //! profiling disabled).
  void TrackBytesSpilled(idx_t amount);
  //! Track memory allocated (thread-safe; always tracked).
  void TrackTotalMemoryAllocated(idx_t amount);
  //! Add parser time measured before the per-statement profiler was started.
  void AddParserTime(const Profiler& parser_timer);

  //! Returns true if the given metric is currently being tracked.
  //! Always returns false when profiling is disabled.
  bool MetricIsTracked(std::string_view key) const;

  //! Start a timer for a metric identified by its struct type.
  template<typename METRIC>
  MetricsTimer StartTimer() {
    return StartTimerInternal(METRIC::Name);
  }
  //! Start a timer for a string-keyed metric (use the template overload when
  //! possible).
  MetricsTimer StartTimerInternal(std::string key);

  void StartExplainAnalyze();

  //! Adds the timings gathered by an OperatorProfiler to this query profiler
  void Flush(OperatorProfiler& profiler);
  //! Adds the top level query information to the global profiler.
  void SetBlockedTime(const double& blocked_thread_time);
  //! Record the peak bytes a streaming result buffered. Called just before the
  //! query ends
  void SetStreamingPeakBufferSize(idx_t peak_bytes);

  void Initialize(const PhysicalOperator& root);

  //! Render the framed query tree (total time + operator tree) into the given
  //! sink. Folding/expansion of the tree is controlled by the renderer
  //! (configured via the profiling renderer settings), not here.
  void RenderQueryTree(BaseTreeRenderer& ss) const;

  //! Render the profiler output as a string, formatted based on the given
  //! ProfilerPrintFormat (or the configured default profiler format when
  //! ProfilerPrintFormat::Default is passed).
  std::string ToString(
    const ProfilerPrintFormat& format = ProfilerPrintFormat::Default()) const;
  //! Render the profiling node tree using the given renderer into the sink
  //! (renders nothing when there is no tree). Called by
  //! TreeRenderer::RenderProfiler for the formats that render the node tree
  //! directly.
  void RenderProfilingNodeTree(TreeRenderer& renderer,
                               BaseTreeRenderer& ss) const;

  // Sanitize a Value::MAP
  static Value JSONSanitize(const Value& input);
  static std::string JSONSanitize(std::string_view text);
  static std::string JSONSanitize(const std::string& text) {
    return JSONSanitize(std::string_view(text));
  }
  static std::string JSONSanitize(const char* text) {
    return JSONSanitize(std::string_view(text));
  }
  static std::string DrawPadded(std::string_view str, idx_t width);
  std::string ToJSON() const;
  void WriteToFile(const char* path, std::string& info) const;
  idx_t GetBytesRead() const;
  idx_t GetBytesWritten() const;

  //! Returns true if the last query produced a profiling tree (i.e. profiling
  //! was enabled and the query succeeded)
  bool HasRoot() const;

 private:
  std::unique_ptr<ProfilingNode> CreateTree(const PhysicalOperator& root,
                                            const idx_t depth = 0);
  void Render(const ProfilingNode& node, BaseTreeRenderer& str) const;
  //! Render the profiler output to a string via the given renderer (nullptr
  //! renders nothing), handling the disabled case. Used for the programmatic /
  //! string paths.
  std::string RenderProfilerOutput(optional_ptr<TreeRenderer> renderer) const;
  //! Print the profiler output directly via the renderer's print sink (nullptr
  //! prints nothing), handling the disabled case. Only used on the
  //! terminal-print paths.
  void PrintProfilerOutput(optional_ptr<TreeRenderer> renderer) const;

 public:
  //! Provides access to the root of the query tree, but ensures there are no
  //! concurrent modifications This can be useful when implementing continuous
  //! profiling or making customizations
  void GetRootUnderLock(
    const std::function<void(optional_ptr<ProfilingNode>)>& callback) {
    absl::MutexLock guard(lock);
    callback(root.get());
  }

 private:
  ClientContext& context;

  //! Whether or not the query profiler is running
  bool running;

  //! Whether or not the query requires profiling
  bool query_requires_profiling;
  //! Whether or not we are running as part of a explain_analyze query
  bool is_explain_analyze;
  bool query_running = false;
  bool profiles_query = false;
  //! Whether root metrics have been finalized for output
  bool metrics_finalized;
  //! The lock used for accessing the global query profiler or flushing
  //! information to it from a thread
  mutable absl::Mutex lock;

  //! The root of the query tree
  std::unique_ptr<ProfilingNode> root;

  std::unique_ptr<GatheredMetrics> metrics;

  //! Top level query information.
  QueryMetrics query_metrics;

  std::unique_ptr<QueryProfileResult> result_tree;

  //! A map of a Physical Operator pointer to a tree node
  TreeMap tree_map;

 public:
  const TreeMap& GetTreeMap() const { return tree_map; }
  //! Top-level query metrics (total/CPU time, bytes read/written, ...), for
  //! renderers that surface a query summary.
  const QueryMetrics& GetQueryMetrics() const { return query_metrics; }
  //! The query text with any EXPLAIN [ANALYZE] wrapper stripped. Used by
  //! renderers that show the query; pretty-printing and highlighting are left
  //! to the renderer (e.g. HTMLTreeRenderer) so this stays catalog-free.
  std::string GetQuerySQL() const;
  //! Render the current profiling tree in the given format (text/json/html/...)
  //! to a string. Unlike ToString this only requires a tree to exist
  //! (HasRoot()), not that profiling is currently enabled - so it can re-render
  //! the last profile after the query has finished (e.g. the shell's ".web"
  //! command).
  std::string RenderProfile(const std::string& format) const;

 private:
  void FinalizeMetricsInternal();
  //! Write metrics to log without acquiring the lock (must be called with lock
  //! held).
  void ToLogInternal() const;

  std::unique_ptr<QueryProfileResult> ToResultTree() const;

  //! Check whether or not an operator type requires query profiling. If none of
  //! the ops in a query require profiling no profiling information is output.
  bool OperatorRequiresProfiling(const PhysicalOperatorType op_type);
};

}  // namespace duckdb
