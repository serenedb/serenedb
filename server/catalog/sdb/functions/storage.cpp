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

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "server/catalog/instance_directory.hpp"
#include "server/catalog/relation.hpp"
#include "server/catalog/sdb/functions/system_functions.hpp"
#include "server/function/table/listing_function.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/relation/plan.hpp"
#include "server/session/connection_context.hpp"
#include "server/storage/column_segment_info.hpp"

namespace duckdb {
namespace {

struct StorageBindData final : TableFunctionData {
  sdb::catalog::Oid oid = 0;
  bool details = false;
  std::shared_ptr<const sdb::catalog::InstanceDirectory> directory;
};

struct ListedSegment {
  ColumnSegmentInfo info;
  const std::string* column = nullptr;
};

class ListedSegments
  : public ListedRows<ListedSegment, irs::TrackedVector<ListedSegment>> {
 public:
  ListedSegments(std::vector<std::string> names,
                 irs::TrackedVector<ListedSegment> rows)
    : ListedRows{std::move(rows)}, _names{std::move(names)} {}

 private:
  std::vector<std::string> _names;
};

std::unique_ptr<FunctionData> BindStorage(ClientContext&,
                                          TableFunctionBindInput& input) {
  using sdb::catalog::Kind;
  auto result = std::make_unique<StorageBindData>();
  const auto relation = input.binder->GetNamedRelation(
    StringValue::Get(input.inputs[0]), sdb::catalog::AclMode::NoRights);
  if (const auto* local = std::get_if<sdb::catalog::LocalRelation>(&relation)) {
    const auto& header = local->object->header;
    if (header.kind != Kind::Table && header.kind != Kind::Index) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_WRONG_OBJECT_TYPE),
                      ERR_MSG("\"", header.name, "\" is not a table"));
    }
    result->oid = header.oid;
    result->directory = local->directory;
  }
  const auto it = input.named_parameters.find("include_segment_info");
  if (it != input.named_parameters.end()) {
    if (it->second.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("Cannot use NULL as argument for include_segment_info"));
    }
    result->details = BooleanValue::Get(it->second);
  }
  return result;
}

constexpr std::tuple kStorageColumns{
  Col{"row_group_id", [](const auto& row) { return row.info.row_group_index; }},
  Col{"column_name", &ListedSegment::column},
  Col{"column_id",
      [](const auto& row) {
        return row.column ? std::optional{row.info.column_id} : std::nullopt;
      }},
  Col{"column_path",
      [](const auto& row) -> const auto& { return row.info.column_path; }},
  Col{"segment_id", [](const auto& row) { return row.info.segment_idx; }},
  Col{"segment_type",
      [](const auto& row) -> const auto& { return row.info.segment_type; }},
  Col{"start", [](const auto& row) { return row.info.segment_start; }},
  Col{"count", [](const auto& row) { return row.info.segment_count; }},
  Col{"compression",
      [](const auto& row) -> const auto& { return row.info.compression_type; }},
  Col{"stats",
      [](const auto& row) -> const auto& { return row.info.segment_stats; },
      &LogicalType::VARIANT},
  Col{"has_updates", [](const auto& row) { return row.info.has_updates; }},
  Col{"persistent", [](const auto& row) { return row.info.persistent; }},
  Col{"block_offset",
      [](const auto& row) {
        return row.info.persistent ? std::optional{row.info.block_offset}
                                   : std::nullopt;
      }},
  Col{"segment_info",
      [](const auto& row) { return NonEmptyText(row.info.segment_info); }},
};

ListedSegments ListSegments(ClientContext& context,
                            TableFunctionInitInput& input) {
  const auto& data = downCast<StorageBindData>(*input.bind_data);
  if (data.oid == 0) {
    return ListedSegments{{}, {}};
  }
  const auto& version =
    data.directory
      ? *data.directory->Version()
      : sdb::ConnectionContext::Get(context).View().VersionOf(data.oid);
  const sdb::catalog::Relation relation = sdb::catalog::LocalRelation{
    .version = &version,
    .object = version.Find(data.oid).get(),
    .directory = data.directory,
  };
  std::vector<std::string> names;
  for (const auto& column : sdb::connector::ColumnsOf(context, relation)) {
    if (column.in_row != sdb::connector::RelationColumn::kNotInRow) {
      if (column.in_row >= names.size()) {
        names.resize(column.in_row + 1);
      }
      names[column.in_row] = column.name;
    }
  }
  auto segments = sdb::connector::SegmentsOf(context, relation, data.details);
  irs::TrackedVector<ListedSegment> rows;
  rows.reserve(segments.size());
  for (auto& segment : segments) {
    const auto* name =
      segment.column_id < names.size() ? &names[segment.column_id] : nullptr;
    rows.push_back({std::move(segment), name});
  }
  return {std::move(names), std::move(rows)};
}

}  // namespace

TableFunction PragmaStorageInfo() {
  auto function = ListingFunction<kStorageColumns, ListSegments, BindStorage>(
    "pragma_storage_info",
    FunctionSignature{}.AddPositionalOnly("table_name", LogicalType::VARCHAR));
  function.GetSignature().WithTypedKwargs("options", [](TypedKwargs& options) {
    options.Add("include_segment_info", LogicalType::BOOLEAN);
  });
  function.required_capability = RoleCapability::Superuser;
  return function;
}

}  // namespace duckdb
