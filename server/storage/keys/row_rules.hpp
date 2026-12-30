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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "iresearch/index/docs_mask/document_mask.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "server/catalog/column_id.hpp"
#include "server/catalog/object.hpp"
#include "server/catalog/oid.hpp"
#include "server/storage/store_version.hpp"

namespace sdb::search {

struct RowsToCheck {
  irs::SegmentView segment;
  std::optional<irs::DocumentMask> rows;
};

irs::TrackedVector<RowsToCheck> RowsSince(const StoreVersion& now,
                                          const StoreVersion& seen);
uint64_t CountRows(std::span<const RowsToCheck> rows) noexcept;

void ScanRows(duckdb::ClientContext& context, const irs::SegmentView& segment,
              const irs::DocumentMask* rows,
              std::span<const connector::ColumnId> columns,
              const std::vector<duckdb::LogicalType>& types,
              absl::FunctionRef<void(duckdb::DataChunk& chunk)> visit);

std::string_view SchemaNameOf(duckdb::ClientContext& context,
                              const catalog::Object& table);

enum class RuleCheck : uint8_t {
  WrittenRows,
  AlteredTable,
};

void CheckRules(duckdb::ClientContext& context, const catalog::Object& table,
                std::span<const catalog::Oid> rules,
                std::span<const RowsToCheck> rows, RuleCheck check);

}  // namespace sdb::search
