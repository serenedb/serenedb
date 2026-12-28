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

#include <absl/strings/str_cat.h>

#include <cstdint>
#include <optional>
#include <string>
#include <tuple>
#include <utility>

#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/iceberg/storage/statistics/iceberg_variant_statistics.hpp"
#include "iresearch/storage/statistics/geometry_stats.hpp"
#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {
namespace {

using Counts = irs::containers::NodeHashMap<int32_t, int64_t>;
using SourceColumns = irs::containers::NodeHashMap<uint64_t, ColumnIndex>;

struct Bounds {
  std::optional<std::string> lower;
  std::optional<std::string> upper;
};

struct ListedColumn {
  const IcebergDataFile& File() const noexcept { return file.entry->data_file; }

  ListedFile file;
  const IcebergColumnDefinition* column = nullptr;
  int32_t id = 0;
  std::string partition;
  std::optional<Bounds> bounds;
};

std::string PartitionText(const IcebergDataFile& file) {
  child_list_t<Value> fields;
  fields.reserve(file.partition_info.size());
  for (const auto& field : file.partition_info) {
    fields.emplace_back(absl::StrCat("r", fields.size()), field.value);
  }
  return Value::STRUCT(std::move(fields)).ToString();
}

const Value& BoundOf(const irs::containers::NodeHashMap<int32_t, Value>& bounds,
                     int32_t id) {
  static const Value kUnknown;
  const auto it = bounds.find(id);
  return it == bounds.end() ? kUnknown : it->second;
}

std::string CornerText(const GeometryExtent& extent, bool lower) {
  const auto number = [](double value) {
    return Value::DOUBLE(value).ToString();
  };
  return absl::StrCat(
    "{\"bbox_x\":", number(lower ? extent.x_min : extent.x_max),
    ",\"bbox_y\":", number(lower ? extent.y_min : extent.y_max), ",\"bbox_z\":",
    extent.HasZ() ? number(lower ? extent.z_min : extent.z_max) : "null",
    ",\"bbox_m\":",
    extent.HasM() ? number(lower ? extent.m_min : extent.m_max) : "null", "}");
}

Bounds ReadBounds(ClientContext& context, const ListedColumn& row) {
  const auto& column = *row.column;
  const auto& lower = BoundOf(row.File().lower_bounds, row.id);
  const auto& upper = BoundOf(row.File().upper_bounds, row.id);
  if (column.type.id() == LogicalTypeId::VARIANT) {
    const auto text = [&](const Value& bound) -> std::optional<std::string> {
      Value decoded;
      if (bound.IsNull() ||
          !IcebergVariantBoundsReader::Deserialize(
            context, bound.GetValueUnsafe<string_t>(), decoded)) {
        return std::nullopt;
      }
      return decoded.ToString();
    };
    return {.lower = text(lower), .upper = text(upper)};
  }
  const auto stats = IcebergPredicateStats::DeserializeBounds(
    context, lower, upper, column.name, column.type);
  if (column.type.id() == LogicalTypeId::GEOMETRY && stats.geometry_stats) {
    const auto& extent = GeometryStats::GetExtent(*stats.geometry_stats);
    return {.lower = CornerText(extent, true),
            .upper = CornerText(extent, false)};
  }
  const auto text = [](const std::optional<Value>& bound) {
    return bound ? std::optional{bound->ToString()} : std::nullopt;
  };
  return {.lower = text(stats.lower_bound), .upper = text(stats.upper_bound)};
}

const Bounds& BoundsOf(ClientContext& context, ListedColumn& row) {
  if (!row.bounds) {
    row.bounds = ReadBounds(context, row);
  }
  return *row.bounds;
}

template<Counts IcebergDataFile::* kCounts>
std::optional<int64_t> CountOf(const ListedColumn& row) {
  const auto& counts = row.File().*kCounts;
  const auto it = counts.find(row.id);
  return it == counts.end() ? std::nullopt : std::optional{it->second};
}

class ListedColumns {
 public:
  explicit ListedColumns(const ListedScan& scan)
    : _files{scan},
      _columns{scan.scan->schema.columns},
      _ids{scan.scan->schema.GetSourceIdMap()},
      _next{_ids.end()} {}

  ListedColumn* Next(ClientContext& context) {
    while (_next == _ids.end()) {
      const auto* file = _files.Next(context);
      if (!file) {
        return nullptr;
      }
      _row.file = *file;
      _row.partition.clear();
      _next = _ids.begin();
    }
    const auto& [id, index] = *_next++;
    _row.id = static_cast<int32_t>(id);
    _row.column = &IcebergTableSchema::GetFromColumnIndex(_columns, index, 0);
    _row.bounds.reset();
    return &_row;
  }
  double Progress() const noexcept { return _files.Progress(); }

 private:
  ListedFiles _files;
  const std::vector<std::unique_ptr<IcebergColumnDefinition>>& _columns;
  const SourceColumns& _ids;
  SourceColumns::const_iterator _next;
  ListedColumn _row;
};

constexpr std::tuple kColumns{
  Col{"status",
      [](const auto& row) {
        return IcebergManifestEntryStatusTypeToString(row.file.entry->status);
      }},
  Col{"content",
      [](const auto& row) {
        return IcebergManifestEntryContentTypeToString(row.File().content);
      }},
  Col{"file_path",
      [](const auto& row) -> const auto& { return row.File().file_path; }},
  Col{"partition",
      [](auto& row) -> const auto& {
        if (row.partition.empty()) {
          row.partition = PartitionText(row.File());
        }
        return row.partition;
      }},
  Col{"column_name",
      [](const auto& row) -> const auto& { return row.column->name; }},
  Col{"column_type",
      [](const auto& row) { return row.column->type.ToString(); }},
  Col{"lower_bound",
      [](ClientContext& context, ListedColumn& row) -> const auto& {
        return BoundsOf(context, row).lower;
      }},
  Col{"upper_bound",
      [](ClientContext& context, ListedColumn& row) -> const auto& {
        return BoundsOf(context, row).upper;
      }},
  Col{"column_size", CountOf<&IcebergDataFile::column_sizes>},
  Col{"value_count", CountOf<&IcebergDataFile::value_counts>},
  Col{"null_value_count", CountOf<&IcebergDataFile::null_value_counts>},
  Col{"nan_value_count", CountOf<&IcebergDataFile::nan_value_counts>},
  Col{"file_sequence_number",
      [](const auto& row) {
        return row.file.entry->GetFileSequenceNumber(*row.file.manifest);
      }},
};

ListedColumns List(ClientContext&, TableFunctionInitInput& input) {
  return ListedColumns{downCast<ListedScan>(*input.bind_data)};
}

}  // namespace

void AddIcebergColumnStats(BuiltinFunctions& loader) {
  loader.AddFunction(ListingFunction<kColumns, List, BindListedFiles>(
    "iceberg_column_stats", ListedTableSignature(true)));
}

}  // namespace duckdb
