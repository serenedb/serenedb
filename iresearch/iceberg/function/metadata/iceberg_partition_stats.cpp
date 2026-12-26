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

#include <array>
#include <cstddef>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>

#include "iresearch/iceberg/core/expression/iceberg_predicate_stats.hpp"
#include "iresearch/iceberg/core/metadata/partition/iceberg_partition_spec.hpp"
#include "iresearch/iceberg/core/metadata/schema/iceberg_table_schema.hpp"
#include "iresearch/iceberg/function/iceberg_functions.hpp"
#include "iresearch/iceberg/function/iceberg_listing.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

struct ListedField {
  const IcebergManifestFile* manifest = nullptr;
  const IcebergPartitionSpecField* field = nullptr;
  const FieldSummary* summary = nullptr;
  const IcebergColumnDefinition* source = nullptr;
  LogicalType type;
  std::optional<IcebergPredicateStats> bounds;
};

const IcebergPredicateStats& BoundsOf(ClientContext& context,
                                      ListedField& row) {
  if (!row.bounds) {
    row.bounds = IcebergPredicateStats::DeserializeBounds(
      context, row.summary->lower_bound, row.summary->upper_bound,
      row.source->name, row.type);
  }
  return *row.bounds;
}

std::optional<std::string> TextOf(const std::optional<Value>& bound) {
  return bound ? std::optional{bound->ToString()} : std::nullopt;
}

class ListedFields {
 public:
  explicit ListedFields(const ListedScan& scan)
    : _scan{*scan.scan}, _manifests{scan.Manifests()} {}

  ListedField* Next(ClientContext&) {
    for (; _manifest != _manifests.size(); ++_manifest, _field = 0) {
      const auto& manifest = _manifests[_manifest].file;
      const auto& summaries = manifest.partitions.field_summary;
      if (_field == summaries.size()) {
        continue;
      }
      const auto& field = SpecOf(manifest).fields[_field];
      const auto& source = IcebergTableSchema::GetFromColumnIndex(
        _scan.schema.columns,
        _scan.schema.GetSourceIdMap().at(field.source_id), 0);
      _row = {
        .manifest = &manifest,
        .field = &field,
        .summary = &summaries[_field++],
        .source = &source,
        .type = field.transform.GetSerializedType(source.type),
      };
      return &_row;
    }
    return nullptr;
  }
  double Progress() const noexcept {
    return _manifest == _manifests.size() ? 100.0 : 0.0;
  }

 private:
  const IcebergPartitionSpec& SpecOf(
    const IcebergManifestFile& manifest) const {
    const auto& specs = _scan.metadata.partition_specs;
    const auto it = specs.find(manifest.partition_spec_id);
    if (it == specs.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                      ERR_MSG("Manifest ", manifest.manifest_path,
                              " references 'partition_spec_id' ",
                              manifest.partition_spec_id,
                              " which doesn't exist"));
    }
    return it->second;
  }

  const IcebergScanInfo& _scan;
  std::span<const IcebergManifestListEntry> _manifests;
  size_t _manifest = 0;
  size_t _field = 0;
  ListedField _row;
};

constexpr std::tuple kColumns{
  Col{"manifest_path",
      [](const auto& row) -> const auto& {
        return row.manifest->manifest_path;
      }},
  Col{"added_snapshot_id",
      [](const auto& row) { return row.manifest->added_snapshot_id; }},
  Col{"partition_spec_id",
      [](const auto& row) { return row.manifest->partition_spec_id; }},
  Col{"partition_field_id",
      [](const auto& row) {
        return Value::UBIGINT(row.field->partition_field_id);
      },
      kListedUnsigned},
  Col{"partition_field_name",
      [](const auto& row) -> const auto& {
        return row.field->GetPartitionSpecFieldName();
      }},
  Col{"partition_source_columns",
      [](const auto& row) {
        return std::array{std::string_view{row.source->name}};
      }},
  Col{"partition_field_transform",
      [](const auto& row) -> const auto& {
        return row.field->transform.RawType();
      }},
  Col{"partition_field_type",
      [](const auto& row) { return row.type.ToString(); }},
  Col{"lower_bound",
      [](ClientContext& context, ListedField& row) {
        return TextOf(BoundsOf(context, row).lower_bound);
      }},
  Col{"upper_bound",
      [](ClientContext& context, ListedField& row) {
        return TextOf(BoundsOf(context, row).upper_bound);
      }},
  Col{"contains_null",
      [](const auto& row) { return row.summary->contains_null; }},
  Col{"contains_nan",
      [](const auto& row) { return row.summary->contains_nan; }},
};

ListedFields List(ClientContext&, TableFunctionInitInput& input) {
  return ListedFields{input.bind_data->Cast<ListedScan>()};
}

}  // namespace

void AddIcebergPartitionStats(BuiltinFunctions& loader) {
  loader.AddFunction(ListingFunction<kColumns, List, BindListedFiles>(
    "iceberg_partition_stats", ListedTableSignature(true)));
}

}  // namespace duckdb
