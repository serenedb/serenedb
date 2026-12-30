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

#include <vector>

#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/containers/reference_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/execution/explain/value.hpp"
#include "server/session/profiler/gathered_metrics.hpp"

namespace duckdb {

struct OperatorMetrics {
  explicit OperatorMetrics() { ResetMetrics(); }

  std::string name;
  PhysicalOperatorType operator_type;

  double time;
  idx_t elements_returned;
  idx_t intermediate_size_bytes;
  idx_t system_peak_buffer_manager_memory;
  idx_t system_peak_temp_directory_size;
  idx_t rows_scanned;
  idx_t row_groups_scanned;
  idx_t total_row_groups_to_scan;
  std::shared_ptr<const InsertionOrderPreservingMap<ExplainValue>>
    final_extra_info;
  idx_t final_extra_info_version;

  profiler_metrics_t GetMetrics(const GatheredMetrics& info,
                                const ExplainParts& parts) const;
  void ResetMetrics() {
    time = 0;
    elements_returned = 0;
    intermediate_size_bytes = 0;
    system_peak_buffer_manager_memory = 0;
    system_peak_temp_directory_size = 0;
    rows_scanned = 0;
    row_groups_scanned = 0;
    total_row_groups_to_scan = 0;
    operator_type = PhysicalOperatorType::INVALID;
    extra_info.clear();
    final_extra_info.reset();
    final_extra_info_version = 0;
  }
  void AddExtraInfo(std::string key, ExplainValue value) {
    extra_info.insert(std::make_pair(std::move(key), std::move(value)));
  }
  void SetExtraInfo(InsertionOrderPreservingMap<ExplainValue> info) {
    extra_info = std::move(info);
  }
  const InsertionOrderPreservingMap<ExplainValue>& GetExtraInfo() const {
    return extra_info;
  }
  void GatherMetrics(ClientContext& context, double elapsed_time,
                     optional_ptr<DataChunk> chunk);
  void Merge(const OperatorMetrics& other);
  void Accumulate(const OperatorMetrics& other);

 private:
  InsertionOrderPreservingMap<ExplainValue> extra_info;
  void MergeInternal(const OperatorMetrics& other);
};

//! The OperatorProfiler measures timings of individual operators
//! This class exists once for all operators and collects `OperatorInfo` for
//! each operator
class OperatorProfiler {
  friend class QueryProfiler;

 public:
  explicit OperatorProfiler(ClientContext& context);
  ~OperatorProfiler() = default;

 public:
  void StartOperator(optional_ptr<const PhysicalOperator> phys_op);
  void EndOperator(optional_ptr<DataChunk> chunk);
  void FinishSource(GlobalSourceState& gstate, LocalSourceState& lstate);
  void FinishSource(const PhysicalOperator& phys_op, GlobalSourceState& gstate,
                    LocalSourceState& lstate);

  //! Adds the timings in the OperatorProfiler (tree) to the QueryProfiler
  //! (tree).
  void Flush(const PhysicalOperator& phys_op);
  OperatorMetrics& GetOperatorMetrics(const PhysicalOperator& phys_op);
  bool OperatorMetricsIsInitialized(const PhysicalOperator& phys_op);
  bool IsEnabled() const { return enabled; }

 public:
  ClientContext& context;

 private:
  //! Whether or not the profiler is enabled
  bool enabled;
  //! The timer used to time the execution time of the individual Physical
  //! Operators
  Profiler op;
  //! The stack of Physical Operators that are currently active
  optional_ptr<const PhysicalOperator> active_operator;
  //! A mapping of physical operators to profiled operator information.
  irs::containers::NodeHashMap<std::reference_wrapper<const PhysicalOperator>,
                               OperatorMetrics,
                               ReferenceHashFunction<const PhysicalOperator>,
                               ReferenceEquality<const PhysicalOperator>>
    operator_metrics;
};

//! Recursive tree mirroring the operator tree.
class ProfilingNode {
 public:
  explicit ProfilingNode() {}
  virtual ~ProfilingNode() = default;

 private:
  OperatorMetrics operator_info;

 public:
  idx_t depth = 0;
  std::vector<std::unique_ptr<ProfilingNode>> children;

 public:
  idx_t GetChildCount() { return children.size(); }
  OperatorMetrics& GetOperatorMetrics() { return operator_info; }
  const OperatorMetrics& GetOperatorMetrics() const { return operator_info; }
  optional_ptr<ProfilingNode> GetChild(idx_t idx) {
    return children[idx].get();
  }
  optional_ptr<ProfilingNode> AddChild(std::unique_ptr<ProfilingNode> child) {
    children.push_back(std::move(child));
    return children.back().get();
  }
};

}  // namespace duckdb
