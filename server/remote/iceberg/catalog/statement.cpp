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

#include "server/remote/iceberg/catalog/statement.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>

#include <algorithm>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/config.hpp"
#include "iresearch/types/geometry_crs.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/containers/find.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/role_capability.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/binder/statement/ddl.hpp"
#include "server/planner/sort_order.hpp"
#include "server/remote/iceberg/catalog/rest.hpp"
#include "server/remote/iceberg/constants.hpp"
#include "server/remote/iceberg/default.hpp"
#include "server/remote/iceberg/expression/transform.hpp"
#include "server/remote/iceberg/metadata/type.hpp"
#include "server/remote/iceberg/options.hpp"
#include "server/remote/iceberg/rest/create_table_request.hpp"
#include "server/remote/iceberg/rest/create_view_request.hpp"
#include "server/remote/sql/statement.hpp"
#include "server/session/connection_context.hpp"
#include "server/session/result/query_result.hpp"
#include "server/session/settings/settings.hpp"

namespace sdb::remote {
namespace {

namespace api = duckdb::rest_api_objects;

using duckdb::IcebergColumnDefinition;
using duckdb::IcebergTableMetadata;
using duckdb::IcebergTableSchema;
using duckdb::LogicalTypeId;
using Info = duckdb::AlterTableInfo;

constexpr const char* kFormat = "format-version";
constexpr int32_t kFirstPartitionField = duckdb::kNoPartitionField + 1;

class FieldIds final {
 public:
  explicit FieldIds(uint64_t last) noexcept : _last{last} {}

  uint64_t Last() const noexcept { return _last; }
  uint64_t operator()() noexcept { return ++_last; }

 private:
  uint64_t _last;
};

std::optional<int32_t> TakeFormat(IcebergProperties& properties) {
  const auto given = properties.extract(kFormat);
  if (!given) {
    return std::nullopt;
  }
  int32_t format = 0;
  if (!absl::SimpleAtoi(given.mapped(), &format)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Can't cast '", kFormat, "' property (",
                            given.mapped(), ") to INTEGER"));
  }
  return format;
}

[[noreturn]] void ThrowNotForTables(std::string_view what) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG(what, " not supported for Iceberg tables"));
}

void CheckColumn(const duckdb::ParsedColumn& column) {
  if (column.IsGenerated()) {
    ThrowNotForTables("Generated columns are");
  }
  if (column.serial) {
    ThrowNotForTables("Serial columns are");
  }
  if (column.identity) {
    ThrowNotForTables("Identity columns are");
  }
  if (column.compression != duckdb::CompressionType::COMPRESSION_AUTO) {
    ThrowNotForTables("Column compression is");
  }
  if (duckdb::TypeVisitor::Contains(
        column.type, [](const duckdb::LogicalType& type) {
          return type.id() == LogicalTypeId::VARCHAR &&
                 !duckdb::StringType::GetCollation(type).empty();
        })) {
    ThrowNotForTables("Column collations are");
  }
}

std::unique_ptr<IcebergColumnDefinition> NewColumn(
  duckdb::ClientContext& context, const duckdb::ParsedColumn& column,
  bool required, int32_t format, FieldIds& ids, IcebergProperties& properties) {
  CheckColumn(column);
  const auto needed =
    duckdb::IcebergTypeHelper::MinimumFormatVersion(column.type);
  if (needed > format) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Column '", column.name, "' of type ", column.type.ToString(),
              " requires Iceberg format-version ", needed, ", the table uses ",
              format));
  }
  const auto value = EvaluateDefault(context, column.value.get(), column.type);
  if (format < duckdb::kIcebergV3 && !value.IsNull()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("non-null DEFAULT values are not supported for <V3 tables"));
  }
  return IcebergColumnDefinition::ParseStructField(
    duckdb::IcebergTypeHelper::CreateIcebergRestType(
      column.name, column.type, required, value, ids,
      static_cast<duckdb::idx_t>(format), properties),
    properties);
}

const IcebergColumnDefinition& SourceOf(const duckdb::ParsedExpression& key,
                                        const IcebergTableSchema& schema,
                                        duckdb::IcebergTransform& transform) {
  std::vector<std::reference_wrapper<const IcebergColumnDefinition>> sources;
  transform = duckdb::IcebergTransform::FromExpression(key, schema, sources);
  if (sources.size() != 1) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Multi-argument transforms are not supported yet!"));
  }
  return sources.front();
}

duckdb::IcebergPartitionSpec PartitionOf(
  std::span<const std::shared_ptr<const duckdb::ParsedExpression>> keys,
  const IcebergTableSchema& schema) {
  duckdb::IcebergPartitionSpec spec{0};
  spec.fields.reserve(keys.size());
  for (const auto& key : keys) {
    auto& field = spec.fields.emplace_back();
    const auto& source = SourceOf(*key, schema, field.transform);
    field.source_id = source.id;
    field.partition_field_id = kFirstPartitionField + spec.fields.size() - 1;
    field.SetPartitionSpecFieldName(source.name);
  }
  return spec;
}

duckdb::IcebergSortOrder SortOf(duckdb::ClientContext& context,
                                std::span<const duckdb::ParsedSortKey> keys,
                                const IcebergTableSchema& schema) {
  duckdb::IcebergSortOrder order{keys.empty() ? duckdb::UNSORTED_SORT_ORDER_ID
                                              : duckdb::INITIAL_SORT_ORDER_ID};
  order.fields.reserve(keys.size());
  for (const auto& key : keys) {
    auto& field = order.fields.emplace_back();
    field.source_id = SourceOf(*key.expression, schema, field.transform).id;
    const auto direction = duckdb::ResolveOrder(context, key.order);
    field.direction =
      direction == duckdb::OrderType::ASCENDING ? "asc" : "desc";
    field.null_order =
      duckdb::ResolveNullOrder(context, direction, key.nulls) ==
          duckdb::OrderByNullType::NULLS_FIRST
        ? "nulls-first"
        : "nulls-last";
  }
  return order;
}

void ReuseFields(const IcebergTableMetadata& metadata,
                 duckdb::IcebergPartitionSpec& spec) {
  uint64_t next = metadata.HasLastPartitionId()
                    ? metadata.GetLastPartitionFieldId() + 1
                    : kFirstPartitionField;
  for (const auto& [_, known] : metadata.partition_specs) {
    for (const auto& field : known.fields) {
      next = std::max(next, field.partition_field_id + 1);
    }
  }
  const auto& current = metadata.GetLatestPartitionSpec().fields;
  for (auto& field : spec.fields) {
    const auto same = [&](const duckdb::IcebergPartitionSpecField& known) {
      return known.Equals(field);
    };
    const duckdb::IcebergPartitionSpecField* found = nullptr;
    if (const auto it = absl::c_find_if(current, same); it != current.end()) {
      found = &*it;
    } else {
      for (const auto& [_, known] : metadata.partition_specs) {
        for (const auto& candidate : known.fields) {
          if (same(candidate) && (!found || candidate.partition_field_id <
                                              found->partition_field_id)) {
            found = &candidate;
          }
        }
      }
    }
    if (found) {
      field = *found;
    } else {
      field.partition_field_id = next++;
    }
  }
}

const duckdb::IcebergSortOrderField* SortedBy(
  const IcebergTableMetadata& metadata, int32_t column) {
  if (!metadata.HasSortOrder()) {
    return nullptr;
  }
  const auto& fields = metadata.GetLatestSortOrder().fields;
  return irs::FindIf(
    fields, [&](const auto& field) { return field.source_id == column; });
}

std::string DescribeSort(const IcebergTableMetadata& metadata,
                         const duckdb::IcebergSortOrderField& field) {
  return absl::StrCat("transform: ", field.transform.RawType(),
                      ", direction: ", field.direction,
                      ", null_order: ", field.null_order);
}

std::optional<std::string> WhyNoChange(const IcebergTableMetadata& metadata,
                                       const IcebergColumnDefinition& column,
                                       const duckdb::LogicalType& type) {
  if (const auto* field = SortedBy(metadata, column.id)) {
    return absl::StrCat(
      " (there is a sort order that refers to the column (sort_order_id: ",
      metadata.GetLatestSortOrder().sort_order_id, ", ",
      DescribeSort(metadata, *field), "))");
  }
  switch (column.type.id()) {
    case LogicalTypeId::SQLNULL:
      return std::nullopt;
    case LogicalTypeId::INTEGER:
      if (type.id() == LogicalTypeId::BIGINT) {
        return std::nullopt;
      }
      break;
    case LogicalTypeId::FLOAT:
      if (type.id() == LogicalTypeId::DOUBLE) {
        return std::nullopt;
      }
      break;
    case LogicalTypeId::DECIMAL: {
      if (type.id() != LogicalTypeId::DECIMAL) {
        break;
      }
      if (duckdb::DecimalType::GetScale(column.type) !=
          duckdb::DecimalType::GetScale(type)) {
        return "(DECIMAL evolution has to preserve the original scale, for "
               "reference: DECIMAL(width, scale))";
      }
      if (duckdb::DecimalType::GetWidth(type) <
          duckdb::DecimalType::GetWidth(column.type)) {
        return "(DECIMAL evolution can only increase the width, not lower it, "
               "for reference: DECIMAL(width, scale))";
      }
      return std::nullopt;
    }
    case LogicalTypeId::DATE: {
      if (type.id() != LogicalTypeId::TIMESTAMP &&
          type.id() != LogicalTypeId::TIMESTAMP_NS) {
        break;
      }
      if (const auto field =
            metadata.GetLatestPartitionSpec().TryGetFieldBySourceId(
              column.id)) {
        return absl::StrCat(
          " (there is a partition field that refers to the column (name: ",
          field->GetPartitionSpecFieldName(),
          ", partition_field_id: ", field->partition_field_id, "))");
      }
      if (metadata.iceberg_version < duckdb::kIcebergV3) {
        return absl::StrCat(
          " (DATE to ",
          type.id() == LogicalTypeId::TIMESTAMP ? "TIMESTAMP" : "TIMESTAMP_NS",
          " is an Iceberg V3 feature)");
      }
      return std::nullopt;
    }
    default:
      break;
  }
  return std::string{};
}

class Alteration final {
 public:
  Alteration(duckdb::ClientContext& context, IcebergChange& change)
    : _context{context},
      _change{change},
      _metadata{change.Metadata()},
      _table{change.Path().back()} {}

  void Do(const Info::AddColumn& add) {
    if (!add.constraints.empty()) {
      ThrowNotForTables("Adding columns with constraints is");
    }
    auto schema = _metadata.GetLatestSchema().Copy();
    auto path = add.parent;
    path.push_back(add.column.name);
    const bool nested = !add.parent.empty();
    auto* parent = nested ? Find(*schema, add.parent) : nullptr;
    if (nested && !parent) {
      Refuse(ERRCODE_UNDEFINED_COLUMN, "The parent column ('",
             absl::StrJoin(add.parent, "."), "') does not exist on the table '",
             _table, "', ADD COLUMN failed to add a new field");
    }
    if (Find(*schema, path)) {
      if (add.if_not_exists) {
        return;
      }
      if (nested) {
        Refuse(ERRCODE_DUPLICATE_COLUMN, "The column ('",
               absl::StrJoin(path, "."), "') already exists on the table '",
               _table, "', ADD COLUMN failed to add a new field");
      }
      Refuse(ERRCODE_DUPLICATE_COLUMN, "Column with name \"", add.column.name,
             "\" already exists!");
    }
    if (nested && parent->type.id() != LogicalTypeId::STRUCT) {
      Refuse(ERRCODE_WRONG_OBJECT_TYPE, "Can't add field '", add.column.name,
             "' to column '", absl::StrJoin(add.parent, "."),
             "', because the parent is not a struct (type: ",
             parent->type.ToString(), ")");
    }
    if (!nested && add.column.type.IsNested()) {
      ThrowNotForTables("ADD COLUMN for Nested Types");
    }
    auto ids = Ids();
    IcebergProperties definitions;
    auto column = NewColumn(_context, add.column, false,
                            _metadata.iceberg_version, ids, definitions);
    WarnOfLosses(_context, add.column.name, add.column.type);
    if (nested) {
      parent->AddChild(std::move(column));
    } else {
      schema->columns.push_back(std::move(column));
    }
    Define(std::move(definitions));
    _change.SetSchema(std::move(schema), ids.Last());
  }

  void Do(const Info::DropColumn& drop) {
    if (drop.cascade) {
      ThrowNotForTables("DROP COLUMN with CASCADE is");
    }
    auto schema = _metadata.GetLatestSchema().Copy();
    const auto* column = Find(*schema, drop.column);
    const bool nested = drop.column.size() > 1;
    if (!column) {
      if (drop.if_exists) {
        return;
      }
      if (nested) {
        Refuse(ERRCODE_UNDEFINED_COLUMN, "The column ('",
               absl::StrJoin(drop.column, "."),
               "') doesnt exist on the table '", _table,
               "', DROP COLUMN failed to remove the field");
      }
      Refuse(ERRCODE_UNDEFINED_COLUMN, "Attempted to drop column '",
             drop.column.front(), "' from table '", _table,
             "', but no column by this name exists in the current schema (id: ",
             schema->schema_id, ")");
    }
    if (nested) {
      DropField(*schema, drop.column, column->name);
    } else {
      CheckUnused(*column);
      std::erase_if(schema->columns,
                    [&](const auto& known) { return known.get() == column; });
      if (schema->columns.empty()) {
        Refuse(ERRCODE_FEATURE_NOT_SUPPORTED, "Cannot drop column: table '",
               _table, "' only has one column remaining!");
      }
    }
    _change.SetSchema(std::move(schema), {});
  }

  void Do(const Info::RenameColumn& rename) {
    auto schema = _metadata.GetLatestSchema().Copy();
    auto* column = Find(*schema, rename.column);
    const bool nested = rename.column.size() > 1;
    if (!column) {
      if (nested) {
        Refuse(ERRCODE_UNDEFINED_COLUMN, "The column ('",
               absl::StrJoin(rename.column, "."),
               "') doesn't exist on the table '", _table,
               "', RENAME COLUMN failed");
      }
      Refuse(ERRCODE_UNDEFINED_COLUMN, "Column with name '",
             rename.column.front(), "' does not exist on the table '", _table,
             "', RENAME COLUMN failed");
    }
    auto path = rename.column;
    path.pop_back();
    if (nested && Find(*schema, path)->type.id() != LogicalTypeId::STRUCT) {
      Refuse(ERRCODE_WRONG_OBJECT_TYPE, "Cannot rename field ",
             rename.column.back(), " from column ", rename.column.front(),
             " - can only rename fields inside a struct");
    }
    path.push_back(rename.new_name);
    if (Find(*schema, path)) {
      if (nested) {
        Refuse(ERRCODE_DUPLICATE_COLUMN, "The column ('",
               absl::StrJoin(path, "."), "') already exists on the table '",
               _table, "', RENAME COLUMN failed to rename the field");
      }
      Refuse(ERRCODE_DUPLICATE_COLUMN, "Column with name '", rename.new_name,
             "' already exists on the table '", _table,
             "', RENAME COLUMN failed");
    }
    column->name = rename.new_name.GetIdentifierName();
    column->RewriteType();
    _change.SetSchema(std::move(schema), {});
  }

  void Do(const Info::SetColumnType& set) {
    if (set.expression || !set.type) {
      ThrowNotForTables("ALTER TYPE with a USING expression is");
    }
    auto schema = _metadata.GetLatestSchema().Copy();
    auto& column = Get(*schema, set.column);
    if (const auto why = WhyNoChange(_metadata, column, *set.type)) {
      Refuse(ERRCODE_CANNOT_COERCE, "Column '", column.name, "' of type '",
             column.type.ToString(), "' can't be altered to type '",
             set.type->ToString(), "'", *why);
    }
    duckdb::optional_idx last;
    if (column.type.id() == LogicalTypeId::SQLNULL) {
      last = FillUnknown(column, *set.type);
      WarnOfLosses(_context, column.name, *set.type);
    } else {
      column.type = *set.type;
    }
    column.RewriteType();
    _change.SetSchema(std::move(schema), last);
  }

  void Do(const Info::SetDefault& set) {
    if (set.column.size() > 1) {
      ThrowNotForTables("Setting a default value on a nested field is");
    }
    auto schema = _metadata.GetLatestSchema().Copy();
    auto& column = Get(*schema, set.column);
    column.SetWriteDefault(
      EvaluateDefault(_context, set.value.get(), column.type),
      static_cast<duckdb::idx_t>(_metadata.iceberg_version));
    _change.SetSchema(std::move(schema), {});
  }

  void Do(const Info::SetNotNull& set) {
    if (set.not_null) {
      Refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
             "Cannot change nullable column to non-nullable");
    }
    if (set.column.size() > 1) {
      ThrowNotForTables("Dropping a NOT NULL constraint on a nested field is");
    }
    auto schema = _metadata.GetLatestSchema().Copy();
    Get(*schema, set.column).required = false;
    _change.SetSchema(std::move(schema), {});
  }

  void Do(const Info::SetSort& set) {
    _change.SetSort(SortOf(_context, set.sort, _metadata.GetLatestSchema()));
  }

  void Do(const Info::SetPartition& set) {
    if (_metadata.iceberg_version < duckdb::kIcebergV2) {
      Refuse(ERRCODE_FEATURE_NOT_SUPPORTED, "Partition evolution on Iceberg V",
             _metadata.iceberg_version, " tables");
    }
    auto spec = PartitionOf(set.partition, _metadata.GetLatestSchema());
    ReuseFields(_metadata, spec);
    _change.SetPartition(std::move(spec));
  }

  void Do(const Info::SetOptions& set) {
    auto properties = PropertiesFrom(_context, set.options);
    if (const auto format = TakeFormat(properties)) {
      if (*format < _metadata.iceberg_version) {
        Refuse(ERRCODE_INVALID_PARAMETER_VALUE,
               "Cannot downgrade format-version from ",
               _metadata.iceberg_version, " to ", *format);
      }
      if (*format > duckdb::MAX_ICEBERG_FORMAT_VERSION) {
        Refuse(ERRCODE_INVALID_PARAMETER_VALUE,
               "Cannot upgrade format-version to ", *format,
               ", the highest supported version is ",
               duckdb::MAX_ICEBERG_FORMAT_VERSION);
      }
      _change.SetFormat(*format);
    }
    if (!properties.empty()) {
      _change.SetProperties(std::move(properties));
    }
  }

  void Do(const Info::ResetOptions& reset) {
    if (!reset.names.empty()) {
      _change.RemoveProperties(reset.names);
    }
  }

  void Do(const auto&) { ThrowNotForTables("This change is"); }

 private:
  template<typename... Parts>
  [[noreturn]] static void Refuse(int code, const Parts&... parts) {
    THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(parts...));
  }

  static IcebergColumnDefinition* Find(IcebergTableSchema& schema,
                                       const Info::Path& path) {
    return schema.GetMutableFromPath(path, nullptr).get();
  }

  IcebergColumnDefinition& Get(IcebergTableSchema& schema,
                               const Info::Path& path) const {
    if (auto* column = Find(schema, path)) {
      return *column;
    }
    Refuse(ERRCODE_UNDEFINED_COLUMN, "Table \"", _table,
           "\" does not have a column with name \"", absl::StrJoin(path, "."),
           "\"");
  }

  FieldIds Ids() const {
    if (!_metadata.last_column_id.IsValid()) {
      Refuse(ERRCODE_DATA_CORRUPTED, "The metadata of table \"", _table,
             "\" has no last-column-id");
    }
    return FieldIds{_metadata.last_column_id.GetIndex()};
  }

  void CheckUnused(const IcebergColumnDefinition& column) const {
    if (const auto field =
          _metadata.GetLatestPartitionSpec().TryGetFieldBySourceId(column.id)) {
      Refuse(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, "Can't drop column '",
             column.name,
             "' as it is referenced by the current partition spec's field: '",
             field->GetPartitionSpecFieldName(),
             "' (field id: ", field->partition_field_id, ")");
    }
    if (const auto* field = SortedBy(_metadata, column.id)) {
      Refuse(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST, "Can't drop column '",
             column.name, "' as it is referenced by sort order ",
             _metadata.GetLatestSortOrder().sort_order_id, " (",
             DescribeSort(_metadata, *field), ")");
    }
  }

  void DropField(IcebergTableSchema& schema, Info::Path path,
                 std::string_view name) const {
    const auto whole = absl::StrJoin(path, ".");
    path.pop_back();
    auto& parent = *Find(schema, path);
    if (parent.type.id() != LogicalTypeId::STRUCT) {
      Refuse(ERRCODE_WRONG_OBJECT_TYPE, "Cannot drop field ", name,
             " from column ", path.front(), " - it's not a struct");
    }
    if (parent.GetChildCount() == 1) {
      Refuse(ERRCODE_FEATURE_NOT_SUPPORTED, "Can't drop field '", whole,
             "' because it's the last field of the STRUCT!");
    }
    parent.RemoveChild(name);
  }

  void Define(IcebergProperties definitions) {
    if (!definitions.empty()) {
      _change.SetProperties(std::move(definitions));
    }
  }

  uint64_t FillUnknown(IcebergColumnDefinition& column,
                       const duckdb::LogicalType& type) {
    auto ids = Ids();
    IcebergProperties definitions;
    bool root = true;
    const auto filled = IcebergColumnDefinition::ParseStructField(
      duckdb::IcebergTypeHelper::CreateIcebergRestType(
        column.name, type, column.required, duckdb::Value{},
        [&] -> duckdb::idx_t {
          return std::exchange(root, false) ? column.id : ids();
        },
        static_cast<duckdb::idx_t>(_metadata.iceberg_version), definitions),
      definitions);
    Define(std::move(definitions));
    column.type = filled->type;
    column.geo_type = filled->geo_type;
    for (const auto& child : filled->GetChildren()) {
      column.AddChild(child->Copy());
    }
    for (auto* value : {&column.initial_default, &column.write_default}) {
      if (*value) {
        *value = std::make_unique<duckdb::Value>(column.type);
      }
    }
    return ids.Last();
  }

  duckdb::ClientContext& _context;
  IcebergChange& _change;
  const IcebergTableMetadata& _metadata;
  const std::string_view _table;
};

}  // namespace

IcebergProperties PropertiesFrom(duckdb::ClientContext& context,
                                 const duckdb::ParsedOptions& given) {
  const auto binder = duckdb::Binder::CreateBinder(context);
  IcebergProperties properties;
  for (const auto& [name, value] :
       duckdb::EvaluateOptions(*binder, given, "WITH")) {
    if (value.IsNull()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
        ERR_MSG("NULL is not supported as a valid option for '", name, "'"));
    }
    auto text = value.ToString();
    if (name == kIcebergLocation) {
      ConnectionContext::Get(context).CheckFileAccess(
        text, duckdb::RoleCapability::WriteServerFiles);
    }
    properties.insert_or_assign(name, std::move(text));
  }
  return properties;
}

int32_t TakeNewFormat(duckdb::ClientContext& context,
                      IcebergProperties& properties) {
  const auto given = TakeFormat(properties);
  const auto format =
    given ? *given
          : static_cast<int32_t>(
              duckdb::Settings::Get<duckdb::IcebergDefaultFormatVersionSetting>(
                context));
  if (format < 1) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The lowest supported iceberg version is 1!"));
  }
  if (format > duckdb::MAX_ICEBERG_FORMAT_VERSION) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("The highest supported iceberg version is ",
                            duckdb::MAX_ICEBERG_FORMAT_VERSION, "!"));
  }
  return format;
}

std::shared_ptr<IcebergTableMetadata> DraftTable(
  duckdb::ClientContext& context, const duckdb::CreateTableInfo& table) {
  if (absl::c_any_of(table.constraints, [](const auto& constraint) {
        return constraint.type != catalog::Constraint::Type::NotNull;
      })) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Only NOT NULL constraints are supported for Iceberg tables"));
  }
  if (!table.tablespace.empty()) {
    ThrowNotForTables("Tablespaces are");
  }
  auto properties = PropertiesFrom(context, table.options);
  const auto format = TakeNewFormat(context, properties);
  auto location = properties.extract(kIcebergLocation);
  return DraftTable(context, table, format,
                    location ? std::move(location.mapped()) : std::string{},
                    std::move(properties));
}

std::shared_ptr<IcebergTableMetadata> DraftTable(
  duckdb::ClientContext& context, const duckdb::CreateTableInfo& table,
  int32_t format, std::string location, IcebergProperties properties) {
  auto metadata = std::make_shared<IcebergTableMetadata>(
    duckdb::IcebergTableMetadataSchemas{});
  metadata->iceberg_version = format;
  metadata->location = std::move(location);
  metadata->table_properties = std::move(properties);

  auto schema = std::make_shared<IcebergTableSchema>();
  schema->schema_id = 0;
  schema->columns.reserve(table.columns.size());
  FieldIds ids{0};
  for (const auto& column : table.columns) {
    const bool required =
      absl::c_any_of(table.constraints, [&](const auto& constraint) {
        return absl::c_linear_search(constraint.columns, column.name);
      });
    schema->columns.push_back(NewColumn(context, column, required, format, ids,
                                        metadata->table_properties));
  }
  metadata->last_column_id = ids.Last();
  metadata->partition_specs.emplace(0, PartitionOf(table.partition, *schema));
  auto order = SortOf(context, table.sort, *schema);
  metadata->default_sort_order_id = order.sort_order_id;
  metadata->sort_specs.emplace(order.sort_order_id, std::move(order));
  metadata->GetSchemasMutable().AddSchemaOrGetExisting(std::move(schema));
  metadata->SetCurrentSchemaId(0);
  return metadata;
}

void WarnOfLosses(duckdb::ClientContext& context, std::string_view column,
                  const duckdb::LogicalType& type) {
  std::ignore =
    duckdb::TypeVisitor::Contains(type, [&](const duckdb::LogicalType& part) {
      if (!duckdb::GeoType::IsGeo(part)) {
        return false;
      }
      if (const auto shape = duckdb::GeoType::GetShape(part)) {
        context.WarnUser(absl::StrCat(
          "column \"", column, "\" will take every shape, not only ",
          duckdb::GeoType::ShapeName(*shape),
          ": the types of Iceberg have no such limit"));
      }
      if (const auto* crs = duckdb::GeoType::GetCRS(part);
          crs &&
          crs->GetType() == duckdb::CoordinateReferenceSystemType::WKT2_2019 &&
          !crs->IsRegistered()) {
        context.WarnUser(absl::StrCat(
          "column \"", column,
          "\" will keep only the name of its coordinate "
          "reference system, \"",
          crs->GetIdentifier(),
          "\": Iceberg stores definitions as PROJJSON, not as WKT"));
      }
      return false;
    });
}

std::string CreateTableBody(const IcebergTableMetadata& metadata,
                            std::string_view name, bool stage) {
  api::CreateTableRequest request;
  request.name = name;
  request.schema = metadata.GetLatestSchema().ToRESTObject();
  if (!metadata.location.empty()) {
    request.location = metadata.location;
  }
  request.partition_spec = metadata.GetLatestPartitionSpec().ToRESTObject();
  request.write_order = metadata.GetLatestSortOrder().ToRESTObject();
  request.stage_create = stage;
  auto& properties = request.properties.emplace(metadata.table_properties);
  properties.insert_or_assign(kFormat, absl::StrCat(metadata.iceberg_version));
  return ToJson(request);
}

catalog::RemoteObject DraftView(const catalog::RemoteCall& call,
                                const duckdb::CreateViewInfo& view,
                                const catalog::RemotePath& target) {
  if (view.secure) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
      ERR_MSG("Secure views are not supported in Iceberg catalogs"));
  }
  catalog::RemoteObject draft{
    .path = target,
    .text = QueryText(call, *view.query),
    .kind = catalog::RemoteKind::View,
  };
  const auto binder = duckdb::Binder::CreateBinder(call.session);
  auto bound = binder->BindRemoteView(call.server, draft);
  auto& names = bound.names;
  if (view.columns.size() > names.size()) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_SYNTAX_ERROR),
      ERR_MSG("CREATE VIEW specifies more column names than columns"));
  }
  absl::c_copy(view.columns, names.begin());
  duckdb::QueryResult::DeduplicateColumns(names);
  draft.columns.reserve(names.size());
  for (size_t i = 0; i != names.size(); ++i) {
    draft.columns.push_back({
      .name = names[i].GetIdentifierName(),
      .type = std::move(bound.types[i]),
    });
  }
  return draft;
}

std::string CreateViewBody(const catalog::RemoteObject& view) {
  api::CreateViewRequest request;
  request.name = view.path.back();
  request.schema.struct_type.type = "struct";
  request.schema.object_1.schema_id = 0;
  auto& fields = request.schema.struct_type.fields;
  fields.reserve(view.columns.size());
  FieldIds ids{0};
  for (const auto& column : view.columns) {
    fields.push_back(std::make_unique<api::StructField>(
      duckdb::IcebergTypeHelper::CreateIcebergRestType(
        column.name, column.type, false, duckdb::Value{}, ids,
        duckdb::kIcebergV2, request.properties)));
  }
  auto& version = request.view_version;
  version.version_id = 1;
  version.schema_id = 0;
  version.timestamp_ms =
    duckdb::Timestamp::GetEpochMs(duckdb::Timestamp::GetCurrentTimestamp());
  version.summary.emplace("engine-name", "SereneDB");
  version.default_namespace.value = absl::StrSplit(view.path.front(), '.');
  auto& text =
    version.representations.emplace_back().sqlview_representation.emplace();
  text.type = duckdb::IcebergConstants::ViewSQLRepresentationType;
  text.dialect = duckdb::IcebergConstants::ViewDuckDBDialect;
  text.sql = view.text;
  return ToJson(request);
}

void AlterTable(duckdb::ClientContext& context, IcebergChange& change,
                const duckdb::AlterTableInfo& info) {
  for (const auto& action : info.actions) {
    std::visit([&](const auto& what) { Alteration{context, change}.Do(what); },
               action);
  }
}

void CommentOn(IcebergChange& change, const duckdb::CommentInfo& comment) {
  if (!comment.constraint.empty()) {
    ThrowNotForTables("Comments on constraints are");
  }
  if (comment.column.empty()) {
    if (comment.comment.empty()) {
      change.RemoveProperties({kIcebergComment});
    } else {
      change.SetProperties({{kIcebergComment, comment.comment}});
    }
    return;
  }
  auto schema = change.Metadata().GetLatestSchema().Copy();
  auto column = schema->GetMutableFromPath({comment.column}, nullptr);
  if (!column) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG("Column with name '", comment.column,
              "' does not exist on the table '", change.Path().back(),
              "', COMMENT ON COLUMN failed"));
  }
  column->doc =
    comment.comment.empty() ? std::nullopt : std::optional{comment.comment};
  change.SetSchema(std::move(schema), {});
}

}  // namespace sdb::remote
