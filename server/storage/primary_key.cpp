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

#include "server/storage/primary_key.hpp"

#include "iresearch/vector/unified_format.hpp"
#include "server/parser/constraints/unique.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

#include "server/optimizer/search/term_dict.hpp"

namespace sdb::connector::primary_key {

std::vector<duckdb::LogicalIndex> KeyColumns(
  const duckdb::TableCatalogEntry& entry) {
  const auto key = entry.GetPrimaryKey();
  if (!key) {
    return {};
  }
  return key->Cast<duckdb::UniqueConstraint>().GetLogicalIndexes(
    entry.GetColumns());
}

std::vector<KeySlot> KeySlots(const duckdb::TableCatalogEntry& entry,
                              const catalog::InvertedIndexConfig& config) {
  const auto& columns = entry.GetColumns();
  const auto key_columns = KeyColumns(entry);
  std::vector<KeySlot> slots;
  slots.reserve(key_columns.size());
  for (const auto index : key_columns) {
    const auto& column = columns.GetColumn(index);
    const auto id = TableColumnId(column);
    const auto* field = config.FindEntry(id);
    slots.emplace_back(
      static_cast<duckdb::idx_t>(index.index),
      column.Name().GetIdentifierName(), column.Type(), id,
      term_dict::LayoutOf(column.Type(), field && field->HasJsonLeafFields()));
  }
  return slots;
}

void VerifyNotNull(duckdb::DataChunk& chunk, std::span<const KeySlot> slots,
                   duckdb::idx_t count) {
  if (count == 0) {
    return;
  }
  duckdb::UnifiedVectorFormat format;
  for (const auto& slot : slots) {
    chunk.data[slot.input_col_idx].ToUnifiedFormat(format);
    if (format.validity.CheckAllValid(count)) {
      continue;
    }
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NOT_NULL_VIOLATION),
                    ERR_MSG("null value in column \"", slot.name,
                            "\" violates not-null constraint"));
  }
}

}  // namespace sdb::connector::primary_key
