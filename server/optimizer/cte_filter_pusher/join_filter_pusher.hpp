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
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/helper.hpp"
#include "server/planner/column_binding.hpp"

namespace duckdb {

class LogicalOperator;
class LogicalCTERef;
class Optimizer;

class CTEJoinFilterPusher {
 public:
  explicit CTEJoinFilterPusher(Optimizer& optimizer) : optimizer(optimizer) {}
  void Optimize(LogicalOperator& op);

 private:
  struct MaterializedCTEInfo {
    explicit MaterializedCTEInfo(LogicalOperator& cte)
      : materialized_cte(cte) {}
    LogicalOperator& materialized_cte;
    std::vector<std::reference_wrapper<LogicalCTERef>> references;
    idx_t position = 0;
    idx_t body_begin = 0;
    idx_t body_end = 0;
  };

  void FindCandidates(LogicalOperator& op);
  bool HasValidDependency(const MaterializedCTEInfo& info);

 private:
  Optimizer& optimizer;
  std::vector<std::unique_ptr<MaterializedCTEInfo>> ctes;
  irs::containers::FlatHashMap<TableIndex, MaterializedCTEInfo*> cte_info_map;
  idx_t cte_count = 0;
};

}  // namespace duckdb
