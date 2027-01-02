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

#include "server/execution/aggregate/group_table.hpp"

#include <absl/algorithm/container.h>

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

GroupTable::GroupTable(const GroupedAggregateData& op_p,
                       TupleDataValidityType group_validity_p)
  : op(op_p), group_validity(group_validity_p) {
  auto layout_types = op.group_types;
  layout_types.emplace_back(LogicalType::HASH);

  auto layout = std::make_shared<TupleDataLayout>();
  auto aggregate_objects = AggregateObject::CreateAggregateObjects(op.bindings);
  layout->Initialize(std::move(layout_types), std::move(aggregate_objects),
                     group_validity);
  layout_ptr = std::move(layout);

  if (op.aggregates.empty() && op.GroupCount() == 1 &&
      !op.group_limit.limit.IsValid() &&
      VectorOperations::HashIdentifies(op.group_types[0].InternalType())) {
    hash_layout_ptr = std::make_shared<TupleDataLayout>();
    hash_layout_ptr->Initialize({LogicalType::HASH},
                                TupleDataValidityType::CANNOT_HAVE_NULL_VALUES);
  }
}

std::vector<column_t> GroupTable::ReadGroupColumns() const {
  std::vector<column_t> columns;
  for (column_t group = 0; group < op.GroupCount(); ++group) {
    if (op.ReadsGroup(group)) {
      columns.push_back(group);
    }
  }
  return columns;
}

bool GroupTable::ReadsTextsOfAllGroups() const {
  return !op.counts_groups && !op.group_limit.limit.IsValid() &&
         absl::c_any_of(ReadGroupColumns(), [&](const column_t column) {
           return !TypeIsConstantSize(op.group_types[column].InternalType());
         });
}

bool GroupTable::StoresHashOnly() const {
  if (!op.aggregates.empty() || op.GroupCount() != 1 ||
      op.group_limit.limit.IsValid()) {
    return false;
  }
  const auto type = op.group_types[0].InternalType();
  return ReadsValues() ? VectorOperations::HashGivesValue(type)
                       : VectorOperations::HashIdentifies(type);
}

std::vector<LogicalType> GroupTable::ScanChunkTypes() const {
  std::vector<LogicalType> types;
  for (const auto column : ReadGroupColumns()) {
    types.push_back(op.group_types[column]);
  }
  types.append_range(op.aggregate_return_types);
  return types;
}

std::unique_ptr<GroupedAggregateHashTable> GroupTable::CreateHT(
  ClientContext& context, const idx_t capacity, const idx_t radix_bits) const {
  if (StoresHashOnly()) {
    return std::make_unique<GroupedAggregateHashTable>(
      context, BufferAllocator::Get(context), std::vector<LogicalType>(),
      op.payload_types, op.bindings, capacity, radix_bits,
      TupleDataValidityType::CANNOT_HAVE_NULL_VALUES);
  }
  return std::make_unique<GroupedAggregateHashTable>(
    context, BufferAllocator::Get(context), op.group_types, op.payload_types,
    op.bindings, capacity, radix_bits, group_validity);
}

void GroupTable::PopulateGroupChunk(DataChunk& group_chunk,
                                    DataChunk& input_chunk) const {
  for (idx_t i = 0; i < op.GroupCount(); ++i) {
    const auto& group = downCast<BoundReferenceExpression>(*op.groups[i]);
    group_chunk.data[i].Reference(input_chunk.data[group.Index()]);
  }
  group_chunk.SetChildCardinality(input_chunk.size());
  group_chunk.Verify();
}

void GroupTable::PopulateOutput(DataChunk& scan_chunk, DataChunk& chunk) const {
  idx_t chunk_index = 0;
  for (idx_t group = 0; group < op.GroupCount(); ++group) {
    if (op.ReadsGroup(group)) {
      chunk.data[group].Reference(scan_chunk.data[chunk_index++]);
    } else {
      ConstantVector::SetNull(chunk.data[group], count_t(scan_chunk.size()));
    }
  }
  for (idx_t col_idx = 0; col_idx < op.aggregates.size(); col_idx++) {
    chunk.data[op.GroupCount() + col_idx].Reference(
      scan_chunk.data[chunk_index++]);
  }
  D_ASSERT(chunk.size() != 0);
}

}  // namespace duckdb
