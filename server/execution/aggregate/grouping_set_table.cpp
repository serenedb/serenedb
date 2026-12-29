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

#include "server/execution/aggregate/grouping_set_table.hpp"

#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "server/planner/expression/reference.hpp"

namespace duckdb {

GroupingSetTable::GroupingSetTable(GroupingSet& grouping_set_p,
                                   const GroupedAggregateData& op_p,
                                   TupleDataValidityType group_validity_p)
  : grouping_set(grouping_set_p), op(op_p), group_validity(group_validity_p) {
  auto groups_count = op.GroupCount();
  for (auto group_idx : ProjectionIndex::GetIndexes(groups_count)) {
    if (grouping_set.find(group_idx) == grouping_set.end()) {
      null_groups.push_back(group_idx);
    }
  }
  if (grouping_set.empty()) {
    // Fake a single group with a constant value for aggregation without groups
    group_types.emplace_back(LogicalType::TINYINT);
  }
  for (auto& entry : grouping_set) {
    group_types.push_back(op.group_types[entry]);
  }
  SetGroupingValues();
  InitializeLayout(group_types, group_validity);
}

void GroupingSetTable::InitializeLayout(std::vector<LogicalType> types,
                                        TupleDataValidityType validity) {
  types.emplace_back(LogicalType::HASH);

  auto layout = std::make_shared<TupleDataLayout>();
  auto aggregate_objects = AggregateObject::CreateAggregateObjects(op.bindings);
  layout->Initialize(std::move(types), std::move(aggregate_objects), validity);
  layout_ptr = std::move(layout);
}

void GroupingSetTable::DropKey() {
  if (HashHoldsKey()) {
    InitializeLayout({}, TupleDataValidityType::CANNOT_HAVE_NULL_VALUES);
  }
}

void GroupingSetTable::SetGroupingValues() {
  // Compute the GROUPING values:
  // For each parameter to the GROUPING clause, we check if the hash table
  // groups on this particular group If it does, we return 0, otherwise we
  // return 1 We then use bitshifts to combine these values
  auto& grouping_functions = op.GetGroupingFunctions();
  for (auto& grouping : grouping_functions) {
    int64_t grouping_value = 0;
    D_ASSERT(grouping.size() < sizeof(int64_t) * 8);
    for (idx_t i = 0; i < grouping.size(); i++) {
      if (grouping_set.find(grouping[i]) == grouping_set.end()) {
        // We don't group on this value!
        grouping_value += 1LL << (grouping.size() - (i + 1));
      }
    }
    grouping_values.push_back(Value::BIGINT(grouping_value));
  }
}

std::shared_ptr<TupleDataLayout> GroupingSetTable::GetLayoutPtr() const {
  return layout_ptr;
}

const TupleDataLayout& GroupingSetTable::GetLayout() const {
  return *layout_ptr;
}

std::vector<column_t> GroupingSetTable::ReadGroupColumns() const {
  std::vector<column_t> columns;
  column_t column = 0;
  for (const auto group : grouping_set) {
    if (op.ReadsGroup(group)) {
      columns.push_back(column);
    }
    column++;
  }
  return columns;
}

bool GroupingSetTable::ReadsValues() const {
  return op.group_reads.empty() ||
         op.group_reads[*grouping_set.begin()] == GroupRead::VALUES;
}

bool GroupingSetTable::HashHoldsKey() const {
  if (grouping_set.size() != 1 || !op.aggregates.empty() ||
      op.group_limit.limit.IsValid()) {
    return false;
  }
  const auto type = group_types[0].InternalType();
  return ReadsValues() ? VectorOperations::HashGivesValue(type)
                       : VectorOperations::HashIdentifies(type);
}

bool GroupingSetTable::CountsGroups() const {
  return HashHoldsKey() && !ReadsValues();
}

std::vector<LogicalType> GroupingSetTable::StoredGroupTypes() const {
  return StoresHashOnly() ? std::vector<LogicalType>() : group_types;
}

TupleDataValidityType GroupingSetTable::StoredValidity() const {
  return StoresHashOnly() ? TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
                          : group_validity;
}

std::vector<LogicalType> GroupingSetTable::ScanChunkTypes() const {
  std::vector<LogicalType> types;
  for (const auto column : ReadGroupColumns()) {
    types.push_back(group_types[column]);
  }
  types.insert(types.end(), op.aggregate_return_types.begin(),
               op.aggregate_return_types.end());
  return types;
}

std::unique_ptr<GroupedAggregateHashTable> GroupingSetTable::CreateHT(
  ClientContext& context, const idx_t capacity, const idx_t radix_bits) const {
  D_ASSERT(StoresHashOnly() == HashHoldsKey());
  return std::make_unique<GroupedAggregateHashTable>(
    context, BufferAllocator::Get(context), StoredGroupTypes(),
    op.payload_types, op.bindings, capacity, radix_bits, StoredValidity());
}

void GroupingSetTable::PopulateGroupChunk(DataChunk& group_chunk,
                                          DataChunk& input_chunk) const {
  idx_t chunk_index = 0;
  // Populate the group_chunk
  for (auto& group_idx : grouping_set) {
    // Retrieve the expression containing the index in the input chunk
    auto& group = op.groups[group_idx];
    D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
    auto& bound_ref_expr = downCast<BoundReferenceExpression>(*group);
    // Reference from input_chunk[group.index] -> group_chunk[chunk_index]
    group_chunk.data[chunk_index++].Reference(
      input_chunk.data[bound_ref_expr.Index()]);
  }
  group_chunk.SetChildCardinality(input_chunk.size());
  // the fake group for empty grouping_set was created with
  // v_size=STANDARD_VECTOR_SIZE - resize to match
  if (grouping_set.empty()) {
    FlatVector::SetSize(group_chunk.data[0], count_t(input_chunk.size()));
  }
  group_chunk.Verify();
}

void GroupingSetTable::PopulateOutput(DataChunk& scan_chunk,
                                      DataChunk& chunk) const {
  idx_t chunk_index = 0;
  for (auto& entry : grouping_set) {
    if (op.ReadsGroup(entry)) {
      chunk.data[entry].Reference(scan_chunk.data[chunk_index++]);
    } else {
      ConstantVector::SetNull(chunk.data[entry], count_t(scan_chunk.size()));
    }
  }
  for (auto null_group : null_groups) {
    ConstantVector::SetNull(chunk.data[null_group], count_t(scan_chunk.size()));
  }
  D_ASSERT(grouping_set.size() + null_groups.size() == op.GroupCount());
  for (idx_t col_idx = 0; col_idx < op.aggregates.size(); col_idx++) {
    chunk.data[op.GroupCount() + col_idx].Reference(
      scan_chunk.data[chunk_index++]);
  }
  D_ASSERT(op.grouping_functions.size() == grouping_values.size());
  for (idx_t i = 0; i < op.grouping_functions.size(); i++) {
    chunk.data[op.GroupCount() + op.aggregates.size() + i].Reference(
      grouping_values[i], count_t(scan_chunk.size()));
  }
  D_ASSERT(chunk.size() != 0);
}

}  // namespace duckdb
