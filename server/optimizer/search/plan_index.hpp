////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <deque>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "server/catalog/column_id.hpp"
#include "server/execution/index_scan/bind.hpp"
#include "server/planner/column_binding.hpp"
#include "server/planner/expression/expression.hpp"
#include "server/planner/operator/aggregate.hpp"
#include "server/planner/operator/cteref.hpp"
#include "server/planner/operator/get.hpp"
#include "server/planner/operator/materialized_cte.hpp"
#include "server/planner/operator/operator.hpp"
#include "server/planner/operator/projection.hpp"

namespace duckdb {

class ClientContext;

}  // namespace duckdb
namespace sdb::optimizer {

duckdb::column_t PrimaryColumn(duckdb::ColumnBinding binding,
                               const duckdb::LogicalGet& get);

duckdb::ColumnBinding AnyColumn(const duckdb::Expression& expr);

connector::ScanBindData* SearchBindOf(duckdb::LogicalOperator& op);

struct AppendedColumn {
  duckdb::idx_t bind_column;
  duckdb::idx_t get_column;
};

class PlannedScan {
 public:
  explicit PlannedScan(duckdb::LogicalGet& get);

  duckdb::LogicalGet& Get() const noexcept { return *_get; }
  connector::ScanBindData& Bind() const noexcept { return *_bind; }

  connector::ColumnId IdAt(duckdb::idx_t get_column) const;
  connector::ColumnId IdOf(duckdb::ColumnBinding binding) const;
  std::span<const connector::ColumnId> Ids();
  duckdb::idx_t GetColumnOf(duckdb::idx_t bind_column);

  void MarkScored() noexcept { _scored = true; }
  bool Scored() const noexcept { return _scored; }
  void MarkOffsets() noexcept { _gives_offsets = true; }
  bool GivesOffsets() const noexcept { return _gives_offsets; }

  AppendedColumn Append(connector::ColumnId id, const duckdb::LogicalType& type,
                        std::string_view name);
  duckdb::idx_t Ensure(connector::ColumnId id, const duckdb::LogicalType& type,
                       std::string_view name);

 private:
  void Index();
  AppendedColumn AppendColumn(connector::ColumnId id,
                              const duckdb::LogicalType& type,
                              std::string_view name);

  duckdb::LogicalGet* _get;
  connector::ScanBindData* _bind;
  std::vector<connector::ColumnId> _ids;
  std::vector<duckdb::idx_t> _get_columns;
  irs::containers::FlatHashMap<connector::ColumnId, duckdb::idx_t>
    _columns_by_id;
  bool _indexed = false;
  bool _scored = false;
  bool _gives_offsets = false;
};

struct ScanColumn {
  PlannedScan* scan = nullptr;
  duckdb::ColumnBinding binding;
  duckdb::idx_t cte_ref = duckdb::DConstants::INVALID_INDEX;
  const duckdb::Expression* computed = nullptr;
  const duckdb::LogicalOperator* set_operation = nullptr;

  explicit operator bool() const noexcept { return scan; }
};

inline bool SameSource(const ScanColumn& lhs, const ScanColumn& rhs) noexcept {
  return lhs.scan == rhs.scan && lhs.set_operation == rhs.set_operation &&
         lhs.cte_ref == rhs.cte_ref;
}

struct ForwardedBinding {
  duckdb::ColumnBinding binding;
  const duckdb::Expression* stop_expr = nullptr;
  duckdb::idx_t cte_ref = duckdb::DConstants::INVALID_INDEX;
};

class PlanIndex {
 public:
  explicit PlanIndex(duckdb::LogicalOperator& root);

  PlannedScan* Scan(duckdb::TableIndex index);
  const duckdb::LogicalProjection* Projection(duckdb::TableIndex index) const;
  ForwardedBinding Walk(duckdb::ColumnBinding binding) const;
  ScanColumn Column(duckdb::ColumnBinding binding,
                    duckdb::idx_t cte_ref = duckdb::DConstants::INVALID_INDEX);
  bool NullPadded(const duckdb::LogicalOperator& op,
                  const PlannedScan& scan) const;
  bool AnyScan() const noexcept { return !_scans.empty(); }
  bool Emptied(duckdb::ColumnBinding binding) const {
    return _emptied.contains(Walk(binding).binding.table_index.index);
  }
  bool StoresExpressions() const noexcept { return _stores_expressions; }

  duckdb::ColumnBinding Expose(duckdb::ClientContext& context,
                               duckdb::ColumnBinding anchor,
                               const PlannedScan& scan,
                               duckdb::idx_t get_column, std::string_view name,
                               const duckdb::LogicalType& type);

  void Add(duckdb::LogicalOperator& op) { Register(op, true); }
  void AddTree(duckdb::LogicalOperator& op) { Visit(op, true); }

 private:
  struct Producer {
    duckdb::LogicalProjection* projection = nullptr;
    PlannedScan* scan = nullptr;
    bool padded = false;
  };
  struct Cte {
    duckdb::LogicalMaterializedCTE* definition = nullptr;
    std::vector<duckdb::LogicalCTERef*> refs;
  };

  const duckdb::Expression* Shown(duckdb::ColumnBinding binding) const;
  const Cte* CteOf(duckdb::TableIndex ref) const;
  std::optional<duckdb::ColumnBinding> InDefinition(
    duckdb::ColumnBinding binding) const;
  void Visit(duckdb::LogicalOperator& op, bool padded);
  void Register(duckdb::LogicalOperator& op, bool padded);
  PlannedScan* AddScan(duckdb::LogicalGet& get, bool padded);

  irs::containers::FlatHashMap<duckdb::idx_t, duckdb::LogicalAggregate*>
    _distincts;
  irs::containers::FlatHashMap<duckdb::idx_t, Producer> _producers;
  irs::containers::FlatHashMap<duckdb::idx_t, Cte> _ctes;
  irs::containers::FlatHashMap<duckdb::idx_t, duckdb::idx_t> _cte_refs;
  irs::containers::FlatHashMap<duckdb::idx_t, const duckdb::LogicalOperator*>
    _unions;
  irs::containers::FlatHashSet<duckdb::idx_t> _emptied;
  std::deque<PlannedScan> _scans;
  bool _stores_expressions = false;
};

}  // namespace sdb::optimizer
