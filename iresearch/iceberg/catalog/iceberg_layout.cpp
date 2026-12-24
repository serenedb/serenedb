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

#include "iresearch/iceberg/catalog/iceberg_layout.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/match.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstdint>
#include <iresearch/common/file_system.hpp>
#include <iresearch/common/multi_file/multi_file_reader.hpp>
#include <iresearch/common/types/date.hpp>
#include <iresearch/common/types/timestamp.hpp>
#include <iresearch/function/builtin_function_lookup.hpp>
#include <iresearch/iceberg/common/iceberg_file_writer.hpp>
#include <iresearch/iceberg/common/iceberg_utils.hpp>
#include <iresearch/iceberg/core/expression/iceberg_transform.hpp>
#include <iresearch/planner/expression/bound_cast_expression.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_reference_expression.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace sdb::remote {
namespace {

using duckdb::Expression;
using duckdb::IcebergColumnDefinition;
using duckdb::IcebergTransformType;
using duckdb::LogicalType;
using duckdb::LogicalTypeId;
using duckdb::Value;
using Files = duckdb::MultiFileReader;

constexpr const char* kFormat = "parquet";
constexpr uint64_t kFileBytes = 512ULL << 20;
constexpr uint64_t kGroupBytes = 128ULL << 20;

struct WriterProperty {
  const char* property;
  const char* option;
};

constexpr WriterProperty kWriterProperties[] = {
  {"write.parquet.compression-codec", "codec"},
  {"write.parquet.compression-level", "compression_level"},
  {"write.parquet.dict-size-bytes", "string_dictionary_page_size_limit"},
  {"write.parquet.page-size-bytes", "data_page_size_limit"},
  {"write.parquet.row-groups-per-file", "row_groups_per_file"},
};

bool IsWritten(const LogicalType& type) noexcept {
  return type.id() != LogicalTypeId::SQLNULL;
}

[[noreturn]] void ThrowNotWritten(std::string_view path,
                                  std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Cannot write \"", path, "\": ", reason,
                          " has no data file representation"));
}

LogicalType WrittenType(const LogicalType& type, const std::string& path) {
  switch (type.id()) {
    case LogicalTypeId::STRUCT: {
      duckdb::child_list_t<LogicalType> fields;
      for (const auto& [name, field] : duckdb::StructType::GetChildTypes(type)) {
        if (IsWritten(field)) {
          fields.emplace_back(name,
                              WrittenType(field, absl::StrCat(path, ".", name)));
        }
      }
      if (fields.empty()) {
        ThrowNotWritten(path,
                        "a struct whose fields are all of type unknown");
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    case LogicalTypeId::LIST: {
      const auto& element = duckdb::ListType::GetChildType(type);
      if (!IsWritten(element)) {
        ThrowNotWritten(path, "a list element of type unknown");
      }
      return LogicalType::LIST(
        WrittenType(element, absl::StrCat(path, ".element")));
    }
    case LogicalTypeId::MAP: {
      const auto& key = duckdb::MapType::KeyType(type);
      const auto& value = duckdb::MapType::ValueType(type);
      if (!IsWritten(key) || !IsWritten(value)) {
        ThrowNotWritten(path, "a map key or value of type unknown");
      }
      return LogicalType::MAP(WrittenType(key, absl::StrCat(path, ".key")),
                              WrittenType(value, absl::StrCat(path, ".value")));
    }
    default:
      return type;
  }
}

Value FieldIdOf(const IcebergColumnDefinition& column) {
  auto id = Value::BIGINT(column.id);
  if (column.GetChildCount() == 0) {
    return id;
  }
  duckdb::child_list_t<Value> ids;
  ids.emplace_back("__duckdb_field_id", std::move(id));
  for (const auto& child : column.GetChildren()) {
    if (IsWritten(child->type)) {
      ids.emplace_back(child->name, FieldIdOf(*child));
    }
  }
  return Value::STRUCT(std::move(ids));
}

duckdb::ColumnIndex SourceOf(const duckdb::IcebergTableSchema& schema,
                             uint64_t field) {
  auto index = schema.TryGetColumnIndexByFieldId(field);
  if (!index) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATA_CORRUPTED),
                    ERR_MSG("Partition source column with id ", field,
                            " not found in schema"));
  }
  return std::move(*index);
}

duckdb::OrderType DirectionOf(const std::string& direction) {
  if (absl::EqualsIgnoreCase(direction, "asc")) {
    return duckdb::OrderType::ASCENDING;
  }
  if (absl::EqualsIgnoreCase(direction, "desc")) {
    return duckdb::OrderType::DESCENDING;
  }
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
    ERR_MSG("Unsupported Iceberg sort direction '", direction, "'"));
}

duckdb::OrderByNullType NullsOf(const std::string& order) {
  if (absl::EqualsIgnoreCase(order, "nulls-first")) {
    return duckdb::OrderByNullType::NULLS_FIRST;
  }
  if (absl::EqualsIgnoreCase(order, "nulls-last")) {
    return duckdb::OrderByNullType::NULLS_LAST;
  }
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Unsupported Iceberg null order '", order, "'"));
}

class Builder final {
 public:
  Builder(duckdb::ClientContext& context,
          const duckdb::IcebergTableMetadata& metadata)
    : _context{context},
      _metadata{metadata},
      _schema{metadata.GetLatestSchema()} {}

  std::unique_ptr<catalog::FileLayout> Build(bool row_ids) {
    Columns(row_ids);
    const auto written = _layout->names.size();
    Partitions();
    Order();
    if (_as_given && _layout->names.size() == _given) {
      _layout->projection.clear();
    }
    Bind(written);
    return std::move(_layout);
  }

 private:
  const std::string* Property(const char* name) const {
    const auto& properties = _metadata.GetTableProperties();
    const auto it = properties.find(name);
    return it == properties.end() ? nullptr : &it->second;
  }

  uint64_t BytesOf(const char* property, uint64_t otherwise) const {
    const auto* value = Property(property);
    return value
             ? duckdb::IcebergUtils::ParseByteSizeOptionallyFormatted(*value)
             : otherwise;
  }

  void Add(std::string name, LogicalType type,
           std::unique_ptr<Expression> value) {
    _as_given &= value->GetExpressionType() ==
                   duckdb::ExpressionType::BOUND_REF &&
                 value->Cast<duckdb::BoundReferenceExpression>().Index() ==
                   _layout->names.size();
    _layout->names.emplace_back(std::move(name));
    _layout->types.push_back(std::move(type));
    _layout->projection.push_back(std::move(value));
  }

  void Columns(bool row_ids) {
    _places.reserve(_schema.columns.size());
    for (const auto& definition : _schema.columns) {
      const auto& column = *definition;
      const auto index = _given++;
      _places.push_back(_layout->names.size());
      if (!IsWritten(column.type)) {
        continue;
      }
      auto type = WrittenType(column.type, column.name);
      std::unique_ptr<Expression> value =
        std::make_unique<duckdb::BoundReferenceExpression>(column.type, index);
      if (type != column.type) {
        value = duckdb::BoundCastExpression::AddCastToType(
          _context, std::move(value), type);
      }
      _field_ids.emplace_back(column.name, FieldIdOf(column));
      Add(column.name, std::move(type), std::move(value));
    }
    if (_layout->names.empty()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Cannot write to a table where every column is of type "
                "unknown: unknown columns are omitted from data files, "
                "leaving no columns to write"));
    }
    if (row_ids) {
      _field_ids.emplace_back("_row_id",
                              Value::BIGINT(Files::ROW_ID_FIELD_ID));
      Add("_row_id", LogicalType::BIGINT,
          std::make_unique<duckdb::BoundReferenceExpression>(
            LogicalType::BIGINT, _given++));
    }
  }

  void Partitions() {
    const auto& spec = _metadata.GetLatestPartitionSpec();
    const bool by_columns = PartitionsByColumns(spec, _schema);
    for (const auto& field : spec.fields) {
      if (field.transform.Type() == IcebergTransformType::VOID) {
        continue;
      }
      if (by_columns) {
        const auto column = SourceOf(_schema, field.source_id);
        _layout->partition_columns.push_back(_places[column.GetPrimaryIndex()]);
        continue;
      }
      _layout->partition_columns.push_back(_layout->names.size());
      auto value = Transform(field.transform, field.source_id);
      auto type = value->GetReturnType();
      Add(field.GetPartitionSpecFieldName(), std::move(type),
          std::move(value));
    }
    _layout->writes_partition_columns = by_columns;
    if (const auto* directories =
          Property("write.object-storage.partitioned-paths")) {
      _layout->partition_directories = duckdb::BooleanValue::Get(
        Value{*directories}.DefaultCastAs(LogicalType::BOOLEAN));
    }
  }

  void Order() {
    if (!_metadata.HasSortOrder()) {
      return;
    }
    const auto& fields = _metadata.GetLatestSortOrder().fields;
    const bool of_file = !_layout->partition_columns.empty();
    _layout->order.reserve(fields.size());
    for (const auto& field : fields) {
      _layout->order.emplace_back(
        DirectionOf(field.direction), NullsOf(field.null_order),
        Transform(field.transform, field.source_id, of_file));
    }
  }

  std::unique_ptr<Expression> Call(
    std::string_view name, std::unique_ptr<Expression> first,
    std::unique_ptr<Expression> second,
    std::unique_ptr<Expression> third = nullptr) const {
    std::vector<std::unique_ptr<Expression>> arguments;
    arguments.reserve(3);
    arguments.push_back(std::move(first));
    arguments.push_back(std::move(second));
    if (third) {
      arguments.push_back(std::move(third));
    }
    return duckdb::BindBuiltinScalarExpression(_context, name,
                                               std::move(arguments));
  }

  static std::unique_ptr<Expression> Constant(Value value) {
    return std::make_unique<duckdb::BoundConstantExpression>(std::move(value));
  }

  std::unique_ptr<Expression> Source(uint64_t field, bool of_file) const {
    const auto index = SourceOf(_schema, field);
    const auto column = index.GetPrimaryIndex();
    const auto place = of_file ? _places[column] : column;
    const auto* definition = _schema.columns[column].get();
    std::unique_ptr<Expression> value =
      std::make_unique<duckdb::BoundReferenceExpression>(
        of_file ? _layout->types[place] : definition->type, place);
    for (const auto& child : index.GetChildIndexes()) {
      definition = definition->GetChildren()[child.GetPrimaryIndex()].get();
      value = Call("struct_extract", std::move(value),
                   Constant(Value{definition->name}));
    }
    return value;
  }

  std::unique_ptr<Expression> Since1970(
    const char* part, Value epoch, std::unique_ptr<Expression> source) const {
    const auto type = [&] {
      switch (const auto& type = source->GetReturnType(); type.id()) {
        case LogicalTypeId::TIMESTAMP_TZ:
          return LogicalType{LogicalType::TIMESTAMP};
        case LogicalTypeId::TIMESTAMP_TZ_NS:
          return LogicalType{LogicalType::TIMESTAMP_NS};
        default:
          return type;
      }
    }();
    source = duckdb::BoundCastExpression::AddDefaultCastToType(
      std::move(source), type);
    return Call("date_diff", Constant(Value{part}), Constant(std::move(epoch)),
                std::move(source));
  }

  std::unique_ptr<Expression> Transform(
    const duckdb::IcebergTransform& transform, uint64_t field,
    bool of_file = false) const {
    auto source = Source(field, of_file);
    const auto day = Value::DATE(duckdb::date_t{0});
    const auto number = [](uint64_t value) {
      return Constant(Value::INTEGER(static_cast<int32_t>(value)));
    };
    switch (transform.Type()) {
      case IcebergTransformType::IDENTITY:
        return source;
      case IcebergTransformType::YEAR:
        return Since1970("year", day, std::move(source));
      case IcebergTransformType::MONTH:
        return Since1970("month", day, std::move(source));
      case IcebergTransformType::DAY:
        return Since1970("day", day, std::move(source));
      case IcebergTransformType::HOUR:
        return Since1970("hour", Value::TIMESTAMP(duckdb::timestamp_t{0}),
                         std::move(source));
      case IcebergTransformType::BUCKET:
        return Call("iceberg_bucket", number(transform.GetBucketModulo()),
                    std::move(source));
      case IcebergTransformType::TRUNCATE:
        return Call("iceberg_truncate", number(transform.GetTruncateWidth()),
                    std::move(source));
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                        ERR_MSG("cannot sort or partition by transform ",
                                transform.RawType()));
    }
  }

  std::string Directory() const {
    if (_metadata.GetLocation().empty()) {
      return {};
    }
    auto& files = duckdb::FileSystem::GetFileSystem(_context);
    auto directory = _metadata.GetDataPath(files);
    if (!files.IsRemoteFile(directory)) {
      files.CreateDirectoriesRecursive(directory);
    }
    if (directory.ends_with(files.PathSeparator(directory))) {
      directory.pop_back();
    }
    return directory;
  }

  void Bind(size_t written) {
    duckdb::CopyInfo info;
    info.format = kFormat;
    info.file_path = Directory();
    info.options["field_ids"].push_back(Value::STRUCT(std::move(_field_ids)));
    info.options["geoparquet_version"].emplace_back("NONE");
    for (const auto& [property, option] : kWriterProperties) {
      if (const auto* value = Property(property)) {
        info.options[option].emplace_back(*value);
      }
    }
    _layout->file_bytes = BytesOf("write.target-file-size-bytes", kFileBytes);
    _layout->group_bytes =
      std::min(BytesOf("write.parquet.row-group-size-bytes", kGroupBytes),
               _layout->file_bytes.GetIndex());
    if (const auto* rows = Property("write.parquet.row-group-size")) {
      uint64_t number;
      if (!absl::SimpleAtoi(*rows, &number)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Invalid format for "
                                "'write.parquet.row-group-size' (",
                                *rows, ")"));
      }
      _layout->group_rows = number;
    }
    duckdb::CopyFunctionBindInput input{
      .info = info,
      .file_extension = info.format,
    };
    _layout->bind_data = _layout->function.copy_to_bind(
      _context, input,
      {_layout->names.begin(), _layout->names.begin() + written},
      {_layout->types.begin(), _layout->types.begin() + written});
    _layout->directory = std::move(info.file_path);
  }

  duckdb::ClientContext& _context;
  const duckdb::IcebergTableMetadata& _metadata;
  const duckdb::IcebergTableSchema& _schema;
  std::unique_ptr<catalog::FileLayout> _layout =
    std::make_unique<catalog::FileLayout>(catalog::FileLayout{
      .extension = kFormat,
      .function = duckdb::WriterOf(kFormat),
    });
  duckdb::child_list_t<Value> _field_ids;
  std::vector<duckdb::idx_t> _places;
  duckdb::idx_t _given = 0;
  bool _as_given = true;
};

}  // namespace

bool PartitionsByColumns(const duckdb::IcebergPartitionSpec& spec,
                         const duckdb::IcebergTableSchema& schema) {
  return absl::c_all_of(spec.fields, [&](const auto& field) {
    if (field.transform.Type() == IcebergTransformType::VOID) {
      return true;
    }
    return field.transform.Type() == IcebergTransformType::IDENTITY &&
           SourceOf(schema, field.source_id).ChildIndexCount() == 0 &&
           IsWritten(schema.GetColumnByFieldId(field.source_id).type);
  });
}

std::unique_ptr<catalog::FileLayout> LayoutOf(
  duckdb::ClientContext& context, const duckdb::IcebergTableMetadata& metadata,
  bool row_ids) {
  return Builder{context, metadata}.Build(row_ids);
}

}  // namespace sdb::remote
