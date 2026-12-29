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

#include "server/execution/dml/row_id_deduplicator.hpp"

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/execution/aggregate/hashtable.hpp"

namespace duckdb {

RowIdDeduplicator::RowIdDeduplicator(ClientContext& context,
                                     std::vector<LogicalType> row_id_types_p)
  : row_id_types(std::move(row_id_types_p)),
    addresses(LogicalType::POINTER),
    new_groups(STANDARD_VECTOR_SIZE) {
  if (row_id_types.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Cannot deduplicate an empty row ID"));
  }
  row_id_chunk.InitializeEmpty(row_id_types);
  hash_table = std::make_unique<GroupedAggregateHashTable>(
    context, Allocator::Get(context), row_id_types);
}

RowIdDeduplicator::~RowIdDeduplicator() = default;

LockedRowIdSet::LockedRowIdSet(ClientContext& context,
                               std::vector<LogicalType> row_id_types)
  : rows(context, std::move(row_id_types)) {}

idx_t LockedRowIdSet::Register(DataChunk& input, idx_t row_id_start) {
  absl::MutexLock guard(lock);
  return rows.Register(input, row_id_start);
}

idx_t RowIdDeduplicator::Register(DataChunk& input, idx_t row_id_start,
                                  optional_ptr<SelectionVector> sel) {
  if (row_id_start >= input.ColumnCount() ||
      input.ColumnCount() - row_id_start != row_id_types.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("Row ID column range does not match the deduplicator types"));
  }
  for (idx_t i = 0; i < row_id_types.size(); i++) {
    auto& input_vector = input.data[row_id_start + i];
    if (input_vector.GetType() != row_id_types[i]) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Row ID type mismatch in deduplicator"));
    }
    row_id_chunk.data[i].Reference(input_vector);
  }
  row_id_chunk.SetCardinalityUnsafe(input.size());
  return Register(row_id_chunk, sel);
}

idx_t RowIdDeduplicator::Register(DataChunk& row_ids,
                                  optional_ptr<SelectionVector> sel) {
  auto count = row_ids.size();
  if (count == 0) {
    return 0;
  }
  addresses.Reserve(count);
  auto& result_sel = sel ? *sel : new_groups;
  if (result_sel.Capacity() < count) {
    result_sel.Initialize(count);
  }
  auto distinct_count =
    hash_table->FindOrCreateGroups(row_ids, addresses, result_sel);
  if (sel) {
    // The hash table may discover new groups in probe order rather than input
    // order.
    result_sel.Sort(distinct_count);
  }
  return distinct_count;
}

}  // namespace duckdb
