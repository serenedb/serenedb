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

#include "server/formats/multi_file/column_mapper.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/name/lookup.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/formats/multi_file/file_columns.hpp"
#include "server/function/builtin/lookup.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/string/functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar/variant/functions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/planner/binder.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/columnref.hpp"
#include "server/planner/expression/comparison.hpp"
#include "server/planner/expression/conjunction.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/iterator.hpp"
#include "server/planner/expression/operator.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder/constant.hpp"
#include "server/planner/filter/expression_filter.hpp"

namespace duckdb {

MultiFileColumnMapper::MultiFileColumnMapper(
  ClientContext& context, MultiFileReader& multi_file_reader,
  MultiFileReaderData& reader_data,
  std::span<const MultiFileColumnDefinition> global_columns,
  std::span<const ColumnIndex> global_column_ids,
  optional_ptr<TableFilterSet> filters, MultiFileList& multi_file_list,
  const virtual_column_map_t& virtual_columns)
  : context(context),
    multi_file_reader(multi_file_reader),
    multi_file_list(multi_file_list),
    reader_data(reader_data),
    global_columns(global_columns),
    global_column_ids(global_column_ids),
    global_filters(filters),
    virtual_columns(virtual_columns) {}

struct MultiFileIndexMapping {
 public:
  explicit MultiFileIndexMapping(MultiFileLocalIndex index) : index(index) {}

 public:
  MultiFileLocalIndex index;
  irs::containers::FlatHashMap<MultiFileGlobalIndex,
                               std::unique_ptr<MultiFileIndexMapping>>
    child_mapping;
};

//! The local to global conversion required for table filters on this column
enum class FilterConversionType {
  COPY_DIRECTLY,
  CAST_FILTER,
  CAST_NULL_CHECK,
  CANNOT_CONVERT,
};

struct MultiFileColumnMap {
  MultiFileColumnMap(MultiFileLocalIndex index, const LogicalType& local_type_p,
                     const LogicalType& global_type_p)
    : mapping(index),
      local_type(local_type_p),
      global_type(global_type_p),
      filter_conversion(local_type == global_type
                          ? FilterConversionType::COPY_DIRECTLY
                          : FilterConversionType::CAST_FILTER) {}
  MultiFileColumnMap(MultiFileIndexMapping mapping_p,
                     const LogicalType& local_type_p,
                     const LogicalType& global_type_p,
                     FilterConversionType filter_conversion)
    : mapping(std::move(mapping_p)),
      local_type(local_type_p),
      global_type(global_type_p),
      filter_conversion(filter_conversion) {}

  MultiFileIndexMapping mapping;
  const LogicalType local_type;
  const LogicalType global_type;
  FilterConversionType filter_conversion;
};

struct ResultColumnMapping {
  irs::containers::FlatHashMap<MultiFileGlobalIndex, MultiFileColumnMap>
    global_to_local;
  std::string error;

 public:
  bool HasError() const { return !error.empty(); }
};

struct ColumnMapResult {
  //! Contains the name of the local column that corresponds to this field
  Value column_map;
  std::unique_ptr<Expression> default_value;
  optional_ptr<const MultiFileColumnDefinition> local_column;
  std::unique_ptr<ColumnIndex> column_index;
  std::unique_ptr<MultiFileIndexMapping> mapping;
};

struct ColumnMapper {
  virtual ~ColumnMapper() = default;
  virtual std::unique_ptr<ColumnMapper> Create(
    std::span<const MultiFileColumnDefinition> local_columns,
    std::span<const MultiFileColumnDefinition> global_columns) const = 0;
  virtual MultiFileLocalIndex Find(
    const MultiFileColumnDefinition& column) const = 0;
  virtual MultiFileLocalIndex FindListChild(
    const MultiFileColumnDefinition& column) const {
    return Find(column);
  }
  virtual std::unique_ptr<Expression> GetDefaultExpression(
    ClientContext& context, const MultiFileColumnDefinition& column,
    bool is_root) const = 0;
};

struct FieldIdMapper : public ColumnMapper {
  explicit FieldIdMapper(std::span<const MultiFileColumnDefinition> columns) {
    for (idx_t col_idx = 0; col_idx < columns.size(); col_idx++) {
      auto& column = columns[col_idx];
      if (column.identifier.IsNull()) {
        continue;
      }
      auto field_id = column.GetIdentifierFieldId();
      field_id_map.emplace(field_id, MultiFileLocalIndex(col_idx));
    }
  }

  std::unique_ptr<ColumnMapper> Create(
    std::span<const MultiFileColumnDefinition> local_columns,
    std::span<const MultiFileColumnDefinition>) const override {
    return std::make_unique<FieldIdMapper>(local_columns);
  }
  MultiFileLocalIndex Find(
    const MultiFileColumnDefinition& column) const override {
    D_ASSERT(!column.identifier.IsNull());
    auto entry = field_id_map.find(column.GetIdentifierFieldId());
    if (entry == field_id_map.end()) {
      return MultiFileLocalIndex();
    }
    return entry->second;
  }
  static std::unique_ptr<Expression> GetDefault(
    ClientContext& context, const MultiFileColumnDefinition& column) {
    auto& default_val = column.default_expression;
    if (!default_val) {
      throw InvalidInputException(
        "Field %s (field id %d) is missing from the file schema and has no "
        "default "
        "expression",
        column.name, column.GetIdentifierFieldId());
    }
    auto binder = Binder::CreateBinder(context);
    ConstantBinder constant_binder(*binder, context, "default value");
    auto expr = default_val->Copy();
    LogicalType target_type = column.type;
    auto bound = constant_binder.Bind(expr, &target_type);
    Value folded;
    if (!bound->IsFoldable() ||
        !ExpressionExecutor::TryEvaluateFoldable(
          context, *bound, folded, std::numeric_limits<idx_t>::max())) {
      return bound;
    }
    // a constant default is kept as a constant so filters on the missing column
    // can be evaluated up front
    return std::make_unique<BoundConstantExpression>(std::move(folded));
  }

  std::unique_ptr<Expression> GetDefaultExpression(
    ClientContext& context, const MultiFileColumnDefinition& column,
    bool is_root) const override {
    return GetDefault(context, column);
  }

 private:
  irs::containers::FlatHashMap<int32_t, MultiFileLocalIndex> field_id_map;
};

struct NameMapper : public ColumnMapper {
  NameMapper(MultiFileColumnMapper& mapper,
             std::span<const MultiFileColumnDefinition> local_columns,
             std::span<const MultiFileColumnDefinition> global_columns)
    : mapper(mapper),
      columns(local_columns, global_columns),
      column_count(local_columns.size()) {}

  std::unique_ptr<ColumnMapper> Create(
    std::span<const MultiFileColumnDefinition> local_columns,
    std::span<const MultiFileColumnDefinition> global_columns) const override {
    return std::make_unique<NameMapper>(mapper, local_columns, global_columns);
  }
  MultiFileLocalIndex Find(
    const MultiFileColumnDefinition& column) const override {
    return columns.Find(column);
  }
  MultiFileLocalIndex FindListChild(
    const MultiFileColumnDefinition& column) const override {
    return column_count == 1 ? MultiFileLocalIndex(0) : Find(column);
  }
  std::unique_ptr<Expression> GetDefaultExpression(
    ClientContext& context, const MultiFileColumnDefinition& column,
    bool is_root) const override {
    if (column.default_expression) {
      // we have an explicit default - return it
      return FieldIdMapper::GetDefault(context, column);
    }
    // no explicit default and no match
    if (is_root) {
      // no match found in a root column - throw an error
      mapper.ThrowColumnNotFoundError(column.GetIdentifierName());
    }
    // no match found in a struct field - replace with NULL
    return std::make_unique<BoundConstantExpression>(Value(column.type));
  }

 private:
  MultiFileColumnMapper& mapper;
  FileColumns columns;
  size_t column_count;
};

void MultiFileColumnMapper::ThrowColumnNotFoundError(
  const std::string& global_column_name) const {
  auto& reader = *reader_data.reader;
  auto& local_columns = reader.GetColumns();

  std::string candidate_names;
  for (auto& column : local_columns) {
    absl::StrAppend(&candidate_names, candidate_names.empty() ? "" : ", ",
                    column.name.GetIdentifierName());
  }
  auto& file_name = reader.GetFileName();
  throw InvalidInputException(
    "Failed to read file \"%s\": schema mismatch in glob: column \"%s\" was "
    "read from "
    "the original file \"%s\", but could not be found in file "
    "\"%s\".\nCandidate names: "
    "%s\nIf you are trying to "
    "read files with different schemas, try setting union_by_name=True",
    file_name, global_column_name, multi_file_list.GetFirstFile().path,
    file_name, candidate_names);
}

//! Check if a column is trivially mappable (i.e. the column is effectively
//! identical to the global column)
static bool IsTriviallyMappable(
  const MultiFileColumnDefinition& global_column,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper, optional_idx expected_idx = optional_idx()) {
  auto entry = mapper.Find(global_column);
  if (!entry.IsValid()) {
    return false;
  }
  auto local_id = entry.GetIndex();
  if (expected_idx.IsValid() && local_id != expected_idx.GetIndex()) {
    return false;
  }
  auto& local_column = local_columns[local_id];
  if (local_column.type != global_column.type) {
    return false;
  }
  if (local_column.children.size() != global_column.children.size()) {
    // child count difference - cannot map trivially
    return false;
  }
  auto nested_mapper =
    mapper.Create(local_column.children, global_column.children);
  for (idx_t i = 0; i < global_column.children.size(); i++) {
    auto& global_child = global_column.children[i];
    bool trivially_mappable = IsTriviallyMappable(
      global_child, local_column.children, *nested_mapper, i);
    if (!trivially_mappable) {
      return false;
    }
  }
  return true;
}

static ColumnMapResult MapColumn(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper,
  MultiFileLocalIndex top_level_index = MultiFileLocalIndex());

static ColumnMapResult MapColumnToLocal(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper, MultiFileLocalIndex local_idx,
  MultiFileLocalIndex top_level_index = MultiFileLocalIndex());

static ColumnMapResult MapColumnList(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  const MultiFileColumnDefinition& local_column,
  const MultiFileLocalIndex& local_id, const ColumnMapper& mapper,
  std::unique_ptr<MultiFileIndexMapping> mapping, const bool is_root) {
  const idx_t expected_list_children = 1;
  if (global_column.children.size() != expected_list_children) {
    throw InvalidInputException(
      "Mismatch between field id children in global_column.children (%d) and "
      "list child in type",
      global_column.children.size());
  }

  auto nested_mapper =
    mapper.Create(local_column.children, global_column.children);
  child_list_t<Value> column_mapping;
  std::unique_ptr<Expression> default_expression;
  irs::containers::FlatHashMap<idx_t, std::reference_wrapper<const ColumnIndex>>
    selected_children;
  if (global_index.HasChildren()) {
    //! FIXME: is this expected for lists??
    for (auto& index : global_index.GetChildIndexes()) {
      selected_children.emplace(index.GetPrimaryIndex(), index);
    }
  }

  std::vector<ColumnIndex> child_indexes;
  auto& global_child = global_column.children[0];

  bool is_selected = true;
  std::reference_wrapper<const ColumnIndex> global_child_index = global_index;
  if (!selected_children.empty()) {
    auto entry = selected_children.find(0);
    if (entry != selected_children.end()) {
      // the column is relevant - set the child index
      global_child_index = entry->second;
    } else {
      // not relevant - ignore the column
      is_selected = false;
    }
  }

  ColumnMapResult child_map;
  if (is_selected) {
    child_map = MapColumnToLocal(
      context, global_child, global_child_index.get(), local_column.children,
      *nested_mapper, nested_mapper->FindListChild(global_child));
  } else {
    // column is not relevant for the query - push a NULL value
    child_map.default_value =
      std::make_unique<BoundConstantExpression>(Value(global_child.type));
  }

  if (child_map.column_index) {
    child_indexes.push_back(std::move(*child_map.column_index));
    mapping->child_mapping.emplace(0, std::move(child_map.mapping));
  }
  if (!child_map.column_map.IsNull()) {
    // found a column mapping for this child - emplace it
    column_mapping.emplace_back("list", std::move(child_map.column_map));
  }

  ColumnMapResult result;
  result.local_column = local_column;
  if (!column_mapping.empty() || !is_root) {
    // we have column mappings at this level - construct the struct
    result.column_map = Value::STRUCT(std::move(column_mapping));
    if (!is_root) {
      // if this is nested we need to refer to the current column at this level
      std::vector<Value> child_list;
      child_list.push_back(Value(local_column.name));
      child_list.push_back(std::move(result.column_map));
      result.column_map = Value::TUPLE(std::move(child_list));
    }
  }
  if (is_selected && child_map.default_value) {
    // we have default values at a previous level wrap it in a "list"
    std::vector<std::unique_ptr<Expression>> default_expressions;
    child_map.default_value->SetAlias("list");
    default_expressions.push_back(std::move(child_map.default_value));

    // auto default_type = LogicalType::STRUCT(std::move(default_type_list));
    result.default_value = BindBuiltinScalarFunction(
      context, StructPackFun::Name, std::move(default_expressions));
  }
  result.column_index = std::make_unique<ColumnIndex>(local_id.GetIndex(),
                                                      std::move(child_indexes));
  if (global_index.HasType()) {
    result.column_index->SetType(local_column.type);
  }
  result.mapping = std::move(mapping);
  return result;
}

static ColumnMapResult MapColumnMapComponent(
  ClientContext& context,
  const irs::containers::FlatHashMap<
    idx_t, std::reference_wrapper<const ColumnIndex>>& selected_children,
  const ColumnIndex& global_index, const ColumnMapper& nested_mapper,
  idx_t component_idx, const MultiFileColumnDefinition& component,
  const MultiFileColumnDefinition& local_map_column) {
  bool is_selected = true;
  std::reference_wrapper<const ColumnIndex> child_index = global_index;
  if (!selected_children.empty()) {
    auto entry = selected_children.find(component_idx);
    if (entry != selected_children.end()) {
      // the column is relevant - set the child index
      child_index = entry->second;
    } else {
      // not relevant - ignore the column
      is_selected = false;
    }
  }

  ColumnMapResult child_map;
  if (is_selected) {
    child_map = MapColumn(context, component, child_index.get(),
                          local_map_column.children, nested_mapper);
  } else {
    // column is not relevant for the query - push a NULL value
    child_map.default_value =
      std::make_unique<BoundConstantExpression>(Value(component.type));
  }
  return child_map;
}

static bool IsNullConstant(const Expression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
         downCast<BoundConstantExpression>(expr).GetValue().IsNull();
}

static ColumnMapResult MapColumnMap(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  const MultiFileColumnDefinition& local_column,
  const MultiFileLocalIndex& local_id, const ColumnMapper& mapper,
  std::unique_ptr<MultiFileIndexMapping> mapping, const bool is_root) {
  const idx_t expected_map_children = 2;
  if (global_column.children.size() != expected_map_children) {
    throw InvalidInputException(
      "Mismatch between field id children in global_column.children (%d) and "
      "map children in type",
      global_column.children.size());
  }

  D_ASSERT(local_column.children.size() == 1);
  auto& local_key_value = local_column.children[0];

  auto nested_mapper =
    mapper.Create(local_key_value.children, global_column.children);
  child_list_t<Value> column_mapping;
  std::vector<std::unique_ptr<Expression>> default_expressions;
  irs::containers::FlatHashMap<idx_t, std::reference_wrapper<const ColumnIndex>>
    selected_children;
  if (global_index.HasChildren()) {
    //! FIXME: is this expected for maps??
    for (auto& index : global_index.GetChildIndexes()) {
      selected_children.emplace(index.GetPrimaryIndex(), index);
    }
  }

  std::vector<ColumnIndex> child_indexes;
  auto& global_key = global_column.children[0];
  auto& global_value = global_column.children[1];

  child_list_t<std::reference_wrapper<const MultiFileColumnDefinition>>
    map_components;
  map_components.emplace_back("key", global_key);
  map_components.emplace_back("value", global_value);

  for (idx_t i = 0; i < map_components.size(); i++) {
    auto& name = map_components[i].first;
    auto& global_component = map_components[i].second;

    auto map_result = MapColumnMapComponent(context, selected_children,
                                            global_index, *nested_mapper, i,
                                            global_component, local_key_value);
    if (name == "key" && map_result.default_value &&
        IsNullConstant(*map_result.default_value)) {
      throw InvalidInputException(
        "'key' of MAP did not map to a value and the registered DEFAULT is "
        "NULL, which is not allowed");
    }

    if (map_result.column_index) {
      child_indexes.push_back(std::move(*map_result.column_index));
      mapping->child_mapping.emplace(i, std::move(map_result.mapping));
    }
    if (!map_result.column_map.IsNull()) {
      // found a column mapping for the component - emplace it
      column_mapping.emplace_back(name, std::move(map_result.column_map));
    }
    if (map_result.default_value) {
      map_result.default_value->SetAlias(name);
      default_expressions.push_back(std::move(map_result.default_value));
    }
  }

  ColumnMapResult result;
  result.local_column = local_column;
  if (!column_mapping.empty() || !is_root) {
    // we have column mappings at this level - construct the struct
    result.column_map = Value::STRUCT(std::move(column_mapping));
    if (!is_root) {
      // if this is nested we need to refer to the current column at this level
      std::vector<Value> child_list;
      child_list.push_back(Value(local_column.name));
      child_list.push_back(std::move(result.column_map));
      result.column_map = Value::TUPLE(std::move(child_list));
    }
  }
  if (!default_expressions.empty()) {
    // we have default values at a previous level wrap it in a "list"
    result.default_value = BindBuiltinScalarFunction(
      context, StructPackFun::Name, std::move(default_expressions));
  }
  std::vector<ColumnIndex> map_indexes;
  map_indexes.emplace_back(0, std::move(child_indexes));

  result.column_index =
    std::make_unique<ColumnIndex>(local_id.GetIndex(), std::move(map_indexes));
  if (global_index.HasType()) {
    result.column_index->SetType(local_column.type);
  }
  result.mapping = std::move(mapping);
  return result;
}

static ColumnMapResult MapColumnStruct(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  const MultiFileColumnDefinition& local_column,
  const MultiFileLocalIndex& local_id, const ColumnMapper& mapper,
  std::unique_ptr<MultiFileIndexMapping> mapping, const bool is_root) {
  auto& struct_children = StructType::GetChildTypes(global_column.type);
  if (struct_children.size() != global_column.children.size()) {
    throw InvalidInputException(
      "Mismatch between field id children in global_column.children and struct "
      "children in type");
  }

  auto nested_mapper =
    mapper.Create(local_column.children, global_column.children);

  if (global_index.IsPushdownExtract()) {
    auto& child_index = global_index.GetChildIndexes()[0];
    auto& child_column = global_column.children[child_index.GetPrimaryIndex()];
    auto child_mapping = MapColumn(context, child_column, child_index,
                                   local_column.children, *nested_mapper);

    if (child_mapping.column_index) {
      std::vector<ColumnIndex> single_child;
      single_child.push_back(std::move(*child_mapping.column_index));
      child_mapping.column_index =
        std::make_unique<ColumnIndex>(local_id.GetIndex(), single_child);
      child_mapping.column_index->SetType(local_column.type);
      child_mapping.column_index->SetPushdownExtract();

      child_mapping.mapping->index = mapping->index;
    }
    return child_mapping;
  }

  child_list_t<Value> column_mapping;
  std::vector<std::unique_ptr<Expression>> default_expressions;
  irs::containers::FlatHashMap<idx_t, std::reference_wrapper<const ColumnIndex>>
    selected_children;
  if (global_index.HasChildren()) {
    for (auto& index : global_index.GetChildIndexes()) {
      selected_children.emplace(index.GetPrimaryIndex(), index);
    }
  }

  std::vector<ColumnIndex> child_indexes;
  for (idx_t i = 0; i < global_column.children.size(); i++) {
    bool is_selected = true;
    std::reference_wrapper<const ColumnIndex> global_child_index = global_index;
    if (!selected_children.empty()) {
      auto entry = selected_children.find(i);
      if (entry != selected_children.end()) {
        // the column is relevant - set the child index
        global_child_index = entry->second;
      } else {
        // not relevant - ignore the column
        is_selected = false;
      }
    }
    auto& global_child = global_column.children[i];
    ColumnMapResult child_map;
    if (is_selected) {
      child_map = MapColumn(context, global_child, global_child_index.get(),
                            local_column.children, *nested_mapper);
    } else {
      // column is not relevant for the query - push a NULL value
      child_map.default_value =
        std::make_unique<BoundConstantExpression>(Value(global_child.type));
    }

    if (child_map.column_index) {
      child_indexes.push_back(std::move(*child_map.column_index));
      mapping->child_mapping.emplace(i, std::move(child_map.mapping));
    }
    if (!child_map.column_map.IsNull()) {
      // found a column mapping for this child - emplace it
      column_mapping.emplace_back(global_child.name,
                                  std::move(child_map.column_map));
    }
    //! FIXME: the 'default_value' should only be used if the STRUCT's default
    //! value is not NULL
    if (child_map.default_value) {
      // found a default value for this child - emplace it
      child_map.default_value->SetAlias(Identifier(global_child.name));
      default_expressions.push_back(std::move(child_map.default_value));
    }
  }

  ColumnMapResult result;
  result.local_column = local_column;

  if (!column_mapping.empty() || !is_root) {
    // we have column mappings at this level - construct the struct
    result.column_map = Value::STRUCT(std::move(column_mapping));
    if (!is_root) {
      // if this is nested we need to refer to the current column at this level
      std::vector<Value> child_list;
      child_list.push_back(Value(local_column.name));
      child_list.push_back(std::move(result.column_map));
      result.column_map = Value::TUPLE(std::move(child_list));
    }
  }

  if (!default_expressions.empty()) {
    result.default_value = BindBuiltinScalarFunction(
      context, StructPackFun::Name, std::move(default_expressions));
  }
  if (child_indexes.empty() && !local_column.children.empty()) {
    child_indexes.emplace_back(0);
  }
  result.column_index = std::make_unique<ColumnIndex>(local_id.GetIndex(),
                                                      std::move(child_indexes));
  if (global_index.HasType()) {
    result.column_index->SetType(local_column.type);
  }
  result.mapping = std::move(mapping);
  return result;
}

static ColumnMapResult MapColumn(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper, MultiFileLocalIndex top_level_index) {
  return MapColumnToLocal(context, global_column, global_index, local_columns,
                          mapper, mapper.Find(global_column), top_level_index);
}

static bool MapFieldsToLocal(ColumnIndex& index, const LogicalType& global_type,
                             const LogicalType& local_type) {
  if (!index.HasChildren()) {
    return true;
  }
  auto& children = index.GetChildIndexesMutable();
  if (global_type.id() != LogicalTypeId::STRUCT ||
      local_type.id() != LogicalTypeId::STRUCT ||
      !absl::c_all_of(children, [](const ColumnIndex& child) {
        return child.HasPrimaryIndex();
      })) {
    if (!index.IsPushdownExtract()) {
      children.clear();
    }
    return true;
  }
  if (index.IsPushdownExtract()) {
    index.SetType(local_type);
  }
  const auto& global_fields = StructType::GetChildTypes(global_type);
  const auto& local_fields = StructType::GetChildTypes(local_type);
  const auto matches = MatchFields(global_type, local_type);
  std::vector<ColumnIndex> fields;
  for (const auto& child : children) {
    const auto global = child.GetPrimaryIndex();
    for (idx_t local = 0; local < matches.size(); ++local) {
      if (!matches[local].IsValid() || matches[local].GetIndex() != global) {
        continue;
      }
      auto field = child.RemapRootIndex(local);
      if (MapFieldsToLocal(field, global_fields[global].second,
                           local_fields[local].second)) {
        fields.push_back(std::move(field));
      }
    }
  }
  children = std::move(fields);
  return !children.empty();
}

static ColumnMapResult MapColumnToLocal(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& global_index,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper, MultiFileLocalIndex local_idx,
  MultiFileLocalIndex top_level_index) {
  bool is_root = top_level_index.IsValid();
  ColumnMapResult result;
  if (!local_idx.IsValid()) {
    // entry not present in map, use default value
    result.default_value =
      mapper.GetDefaultExpression(context, global_column, is_root);
    return result;
  }
  // the field exists! get the local column
  auto& local_column = local_columns[local_idx];
  auto& read_type =
    (is_root || global_index.IsPushdownExtract()) && global_index.HasType()
      ? global_index.GetScanType()
      : global_column.type;
  if (local_column.type.id() == LogicalTypeId::SQLNULL) {
    // An explicitly NULL field can represent any result type, including a
    // nested field. Do not feed it into remap_struct, which requires matching
    // nested source types.
    result.default_value =
      std::make_unique<BoundConstantExpression>(Value(read_type));
    return result;
  }
  auto mapping_idx = is_root ? top_level_index : local_idx;
  auto mapping = std::make_unique<MultiFileIndexMapping>(mapping_idx);
  if (global_column.children.empty() || !local_column.type.IsNested()) {
    // Map directly when no child remapping is needed or the source requires a
    // scalar cast.
    result.column_map = Value(local_column.name);
    result.column_index = std::make_unique<ColumnIndex>(
      global_index.RemapRootIndex(local_idx.GetIndex()));
    if ((global_column.children.empty() || global_index.IsPushdownExtract()) &&
        !MapFieldsToLocal(*result.column_index, global_column.type,
                          local_column.type)) {
      ColumnMapResult missing;
      missing.default_value =
        std::make_unique<BoundConstantExpression>(Value(read_type));
      return missing;
    }
    result.mapping = std::move(mapping);
    result.local_column = local_column;
    return result;
  }

  // nested type - check if the field identifiers match and if we need to remap
  D_ASSERT(global_column.type.IsNested());
  if (global_column.type.id() != local_column.type.id()) {
    throw BinderException(
      "Failed to map file-column of type '%s' to result-column of type '%s'",
      local_column.type, global_column.type);
  }

  switch (global_column.type.id()) {
    case LogicalTypeId::STRUCT:
      return MapColumnStruct(context, global_column, global_index, local_column,
                             local_idx, mapper, std::move(mapping), is_root);
    case LogicalTypeId::LIST:
      return MapColumnList(context, global_column, global_index, local_column,
                           local_idx, mapper, std::move(mapping), is_root);
    case LogicalTypeId::MAP:
      return MapColumnMap(context, global_column, global_index, local_column,
                          local_idx, mapper, std::move(mapping), is_root);
    case LogicalTypeId::ARRAY: {
      throw NotImplementedException("Can't map an ARRAY with nested children!");
    }
    default:
      throw NotImplementedException(
        "MapColumn for children of type %s not implemented",
        global_column.type.ToString());
  }
}

static const LogicalType& ExtractedType(const LogicalType& type,
                                        const ColumnIndex& index) {
  if (!index.HasChildren() || !StructType::IsStruct(type)) {
    return type;
  }
  const auto& child = index.GetChildIndex(0);
  return ExtractedType(StructType::GetChildType(type, child.GetPrimaryIndex()),
                       child);
}

static std::unique_ptr<Expression> ExtractFields(
  ClientContext& context, std::unique_ptr<Expression> value,
  const ColumnIndex& index) {
  if (!index.HasChildren()) {
    return value;
  }
  const auto& field = index.GetChildIndex(0);
  const bool is_struct = field.HasPrimaryIndex();
  std::vector<std::unique_ptr<Expression>> arguments;
  arguments.push_back(std::move(value));
  arguments.push_back(std::make_unique<BoundConstantExpression>(
    is_struct ? Value::BIGINT(static_cast<int64_t>(field.GetPrimaryIndex() + 1))
              : Value(field.GetFieldName())));
  return ExtractFields(
    context,
    BindBuiltinScalarFunction(
      context, is_struct ? StructExtractAtFun::Name : VariantExtractFun::Name,
      std::move(arguments)),
    field);
}

static std::unique_ptr<Expression> ConstructMapExpression(
  ClientContext& context, MultiFileLocalIndex local_idx,
  ColumnMapResult& mapping, const LogicalType& declared_type,
  const LogicalType& scan_type, const LogicalType& local_column_type,
  bool is_trivially_mappable) {
  std::unique_ptr<Expression> expr = std::make_unique<BoundReferenceExpression>(
    local_column_type, local_idx.GetIndex());
  if (mapping.column_map.type().id() == LogicalTypeId::TUPLE) {
    auto child_mapping = StructValue::GetChildren(mapping.column_map)[1];
    mapping.column_map = std::move(child_mapping);
  }
  const bool can_use_remap_struct =
    declared_type.IsNested() &&
    (mapping.column_map.IsNull() ||
     mapping.column_map.type().id() == LogicalTypeId::STRUCT) &&
    !is_trivially_mappable && local_column_type.IsNested();
  if (!can_use_remap_struct) {
    // not a struct - potentially add a cast
    return BoundCastExpression::AddCastToType(context, std::move(expr),
                                              scan_type);
  }
  // generate the remap_struct function call
  std::vector<std::unique_ptr<Expression>> children;
  children.push_back(std::move(expr));
  children.push_back(
    std::make_unique<BoundConstantExpression>(Value(declared_type)));
  children.push_back(
    std::make_unique<BoundConstantExpression>(std::move(mapping.column_map)));
  if (!mapping.default_value) {
    children.push_back(std::make_unique<BoundConstantExpression>(Value()));
  } else {
    children.push_back(std::move(mapping.default_value));
  }
  expr = BindBuiltinScalarFunction(context, RemapStructFun::Name,
                                   std::move(children));
  return BoundCastExpression::AddCastToType(context, std::move(expr),
                                            scan_type);
}

enum class Extraction : uint8_t {
  ByReader,
  NullValue,
  FromColumn,
};

static Extraction ExtractionOf(const LogicalType& global_type,
                               const LogicalType& local_type,
                               const ColumnIndex& index) {
  if (local_type.id() == LogicalTypeId::SQLNULL) {
    return Extraction::NullValue;
  }
  if (!index.IsPushdownExtract()) {
    return global_type != local_type && global_type != index.GetScanType()
             ? Extraction::FromColumn
             : Extraction::ByReader;
  }
  if (global_type.id() != local_type.id()) {
    return Extraction::FromColumn;
  }
  if (global_type.id() != LogicalTypeId::STRUCT) {
    return Extraction::ByReader;
  }
  const auto& field = index.GetChildIndex(0);
  const auto matches = MatchFields(global_type, local_type);
  const auto local = absl::c_find_if(matches, [&](const optional_idx& match) {
    return match.IsValid() && match.GetIndex() == field.GetPrimaryIndex();
  });
  return local == matches.end()
           ? Extraction::NullValue
           : ExtractionOf(
               StructType::GetChildType(global_type, field.GetPrimaryIndex()),
               StructType::GetChildType(local_type, local - matches.begin()),
               field);
}

static Extraction ExtractionOf(
  ClientContext& context, const MultiFileColumnDefinition& global_column,
  const ColumnIndex& index,
  std::span<const MultiFileColumnDefinition> local_columns,
  const ColumnMapper& mapper, bool is_root) {
  const auto local_idx = mapper.Find(global_column);
  if (!local_idx.IsValid()) {
    return !is_root && IsNullConstant(*mapper.GetDefaultExpression(
                         context, global_column, false))
             ? Extraction::NullValue
             : Extraction::FromColumn;
  }
  const auto& local_column = local_columns[local_idx];
  if (global_column.children.empty() ||
      local_column.type.id() == LogicalTypeId::SQLNULL) {
    return ExtractionOf(global_column.type, local_column.type, index);
  }
  if (!index.IsPushdownExtract()) {
    return Extraction::ByReader;
  }
  if (global_column.type.id() != local_column.type.id()) {
    return Extraction::FromColumn;
  }
  if (global_column.type.id() != LogicalTypeId::STRUCT) {
    return Extraction::ByReader;
  }
  const auto& field = index.GetChildIndex(0);
  return ExtractionOf(
    context, global_column.children[field.GetPrimaryIndex()], field,
    local_column.children,
    *mapper.Create(local_column.children, global_column.children), false);
}

static ColumnIndex PathWithoutExtract(const ColumnIndex& index) {
  std::vector<ColumnIndex> fields;
  for (const auto& field : index.GetChildIndexes()) {
    if (field.HasPrimaryIndex()) {
      fields.push_back(PathWithoutExtract(field));
    }
  }
  return ColumnIndex(index.GetPrimaryIndex(), std::move(fields));
}

static std::unique_ptr<Expression> Extract(ClientContext& context,
                                           std::unique_ptr<Expression> column,
                                           const ColumnIndex& index) {
  if (IsNullConstant(*column)) {
    return std::make_unique<BoundConstantExpression>(
      Value(index.GetScanType()));
  }
  auto field = BoundCastExpression::AddCastToType(
    context, ExtractFields(context, std::move(column), index),
    index.GetScanType());
  return field->IsFoldable()
           ? std::make_unique<BoundConstantExpression>(
               ExpressionExecutor::EvaluateScalar(context, *field))
           : std::move(field);
}

ResultColumnMapping MultiFileColumnMapper::CreateColumnMappingByMapper(
  const ColumnMapper& mapper) {
  auto& reader = *reader_data.reader;
  auto& local_columns = reader.GetColumns();

  ResultColumnMapping result;

  // loop through the schema definition
  auto& expressions = reader_data.expressions;
  for (idx_t i = 0; i < global_column_ids.size(); i++) {
    auto global_idx = MultiFileGlobalIndex(i);

    optional_idx constant_idx;
    for (idx_t j = 0; j < reader_data.constant_map.size(); j++) {
      auto constant_index = MultiFileConstantMapIndex(j);
      auto& entry = reader_data.constant_map[constant_index];
      if (entry.column_idx.GetIndex() == i) {
        constant_idx = j;
        break;
      }
    }
    if (constant_idx.IsValid()) {
      // this column is constant for this file
      auto constant_index = MultiFileConstantMapIndex(constant_idx.GetIndex());
      auto& constant_entry = reader_data.constant_map[constant_index];
      expressions.push_back(
        std::make_unique<BoundConstantExpression>(constant_entry.value));
      continue;
    }

    // Handle any generate columns that are not in the schema (currently only
    // file_row_number)
    auto& global_id = global_column_ids[i];
    auto global_column_id = global_id.GetPrimaryIndex();
    optional_ptr<MultiFileColumnDefinition> global_column_reference;

    optional_ptr<const MultiFileColumnDefinition> global_column_p;
    auto local_idx = MultiFileLocalIndex(reader.column_ids.size());
    if (IsVirtualColumn(global_column_id)) {
      // virtual column - look it up in the virtual column entry map
      auto virtual_entry = virtual_columns.find(global_column_id);
      if (virtual_entry == virtual_columns.end()) {
        throw InternalException(
          "Virtual column id %d not found in virtual columns map",
          global_column_id);
      }
      auto& virtual_column_type = virtual_entry->second.type;
      // check if this column is constant for the entire file
      auto constant_expr = multi_file_reader.GetConstantVirtualColumn(
        reader_data, global_column_id, virtual_column_type);
      if (constant_expr) {
        // the column is constant for the entire file - handle it
        expressions.push_back(std::move(constant_expr));
        continue;
      }
      // the column is not constant for the file
      // get the expression to evaluate the column OR the global column to read
      // into
      auto virtual_column_bind_result =
        multi_file_reader.GetVirtualColumnExpression(
          context, reader_data, local_columns, global_column_id,
          virtual_column_type, local_idx);
      auto bind_result_type = virtual_column_bind_result.GetType();
      switch (bind_result_type) {
        case MultiFileReaderVirtualColumnBinding::VirtualColumnBindingType::
          CONSTANT: {
          expressions.push_back(std::make_unique<BoundConstantExpression>(
            virtual_column_bind_result.constant));
          continue;
        }
        case MultiFileReaderVirtualColumnBinding::VirtualColumnBindingType::
          EXPRESSION: {
          auto& expr = virtual_column_bind_result.expression;
          auto& column_ids =
            virtual_column_bind_result.local_virtual_column_ids;

          auto is_reference =
            expr->GetExpressionType() == ExpressionType::BOUND_REF;
          expressions.push_back(std::move(expr));

          // add the virtual column to the reader
          bool seen_virtual_column = false;
          for (auto& id : column_ids) {
            if (!IsVirtualColumn(id)) {
              reader.column_ids.push_back(MultiFileLocalColumnId(id));
              reader.column_indexes.push_back(global_id.RemapRootIndex(id));
              continue;
            }
            if (seen_virtual_column) {
              throw InternalException(
                "GetVirtualColumnExpression is only allowed to return one "
                "virtual "
                "column id for the EXPRESSION result");
            }
            seen_virtual_column = true;
            MultiFileLocalColumnId local_id(reader.columns.size());
            auto local_index = global_id.RemapRootIndex(local_id.GetId());

            reader.columns.emplace_back(
              virtual_entry->second.name.GetIdentifierName(),
              virtual_column_type);
            reader.column_ids.push_back(local_id);
            reader.column_indexes.push_back(std::move(local_index));
            reader.AddVirtualColumn(id);
          }

          // set it as being projected in this spot
          MultiFileColumnMap index_mapping(local_idx, virtual_column_type,
                                           virtual_column_type);
          if (!is_reference) {
            index_mapping.filter_conversion =
              FilterConversionType::CANNOT_CONVERT;
          }
          result.global_to_local.insert(
            std::make_pair(global_idx, std::move(index_mapping)));
          continue;
        }
        case MultiFileReaderVirtualColumnBinding::VirtualColumnBindingType::
          COLUMN_REFERENCE: {
          global_column_p = virtual_column_bind_result.global_column_reference;
          break;
        }
      }
    } else {
      global_column_p = global_columns[global_column_id];
    }

    const auto& global_column = *global_column_p;
    if (reader.UseCastMap()) {
      // reader is responsible for converting types - perform a top-level match
      // only
      auto entry = mapper.Find(global_column);
      if (!entry.IsValid()) {
        // the file lacks the column - it takes its default value, and is an
        // error when it has none
        reader_data.expressions.push_back(
          mapper.GetDefaultExpression(context, global_column, true));
        continue;
      }
      MultiFileLocalColumnId local_id(entry.GetIndex());
      auto local_index = global_id.RemapRootIndex(local_id.GetId());
      auto& global_type = global_column.type;
      auto expr = std::make_unique<BoundReferenceExpression>(
        global_type, local_idx.GetIndex());
      if (global_type != local_columns[local_id.GetId()].type) {
        reader.cast_map[local_id.GetId()] = global_type;
        // if types are not equivalent we need to remove the child indexes
        local_index.GetChildIndexesMutable().clear();
      }
      reader_data.expressions.push_back(std::move(expr));

      MultiFileColumnMap index_mapping(local_idx, global_type, global_type);
      result.global_to_local.insert(
        std::make_pair(global_idx, std::move(index_mapping)));
      reader.column_ids.push_back(local_id);
      reader.column_indexes.push_back(std::move(local_index));
      continue;
    }

    const auto global_column_type =
      global_id.HasType() ? global_id.GetScanType() : global_column.type;
    const auto extraction = global_id.HasType()
                              ? ExtractionOf(context, global_column, global_id,
                                             local_columns, mapper, true)
                              : Extraction::ByReader;
    if (extraction == Extraction::NullValue) {
      reader_data.expressions.push_back(
        std::make_unique<BoundConstantExpression>(Value(global_column_type)));
      continue;
    }
    const bool from_column = extraction == Extraction::FromColumn;
    const auto map = [&](const ColumnIndex& index) {
      return MapColumn(context, global_column, index, local_columns, mapper,
                       local_idx);
    };
    auto column_map =
      from_column ? map(PathWithoutExtract(global_id)) : map(global_id);
    if (!column_map.column_index) {
      // no columns were emitted
      auto& value = column_map.default_value;
      reader_data.expressions.push_back(
        from_column ? Extract(context, std::move(value), global_id)
                    : BoundCastExpression::AddCastToType(
                        context, std::move(value), global_column_type));
      continue;
    }
    auto trivial_map =
      IsTriviallyMappable(global_column, local_columns, mapper);
    auto local_index = std::move(column_map.column_index);
    auto local_id = local_index->GetPrimaryIndex();
    auto& local_type = local_columns[local_id].type;
    const bool measures =
      global_column.length_of && !local_columns[local_id].length_of;
    auto local_column_type =
      local_index->HasType() ? local_index->GetScanType() : local_type;
    std::unique_ptr<Expression> expr;
    auto filter_conversion = trivial_map ? FilterConversionType::COPY_DIRECTLY
                                         : FilterConversionType::CAST_FILTER;
    if (from_column) {
      expr = Extract(context,
                     ConstructMapExpression(
                       context, local_idx, column_map, global_column.type,
                       global_column.type, local_column_type, trivial_map),
                     global_id);
      filter_conversion = FilterConversionType::CANNOT_CONVERT;
    } else if (measures) {
      std::vector<std::unique_ptr<Expression>> value;
      value.push_back(ConstructMapExpression(
        context, local_idx, column_map, *global_column.length_of,
        *global_column.length_of, local_column_type, trivial_map));
      expr = BindBuiltinScalarFunction(context, OctetLengthFun::Name,
                                       std::move(value));
      filter_conversion = FilterConversionType::CAST_NULL_CHECK;
    } else {
      const auto& declared_type =
        global_id.IsPushdownExtract()
          ? ExtractedType(global_column.type, global_id)
          : global_column.type;
      expr = ConstructMapExpression(context, local_idx, column_map,
                                    declared_type, global_column_type,
                                    local_column_type, trivial_map);
      if (local_column_type.IsNested() && declared_type != global_column_type) {
        filter_conversion = FilterConversionType::CANNOT_CONVERT;
      }
    }
    reader_data.expressions.push_back(std::move(expr));

    MultiFileColumnMap index_mapping(std::move(*column_map.mapping),
                                     local_column_type, global_column_type,
                                     filter_conversion);
    result.global_to_local.insert(
      std::make_pair(global_idx, std::move(index_mapping)));
    reader.column_ids.emplace_back(local_id);
    reader.column_indexes.push_back(std::move(*local_index));
  }
  D_ASSERT(global_column_ids.size() == reader_data.expressions.size());
  return result;
}

ResultColumnMapping MultiFileColumnMapper::CreateColumnMapping(
  MultiFileColumnMappingMode mapping_mode) {
  auto& reader = *reader_data.reader;
  reader.columns.reserve(reader.columns.size() + global_column_ids.size());
  auto& local_columns = reader.GetColumns();
  switch (mapping_mode) {
    case MultiFileColumnMappingMode::BY_NAME: {
      // we have expected types: create a map of name -> (local) column id
      NameMapper name_map(*this, local_columns, global_columns);
      return CreateColumnMappingByMapper(name_map);
    }
    case MultiFileColumnMappingMode::BY_FIELD_ID: {
#ifdef DEBUG
      //! Make sure the global columns have field_ids to match on
      for (auto& column : global_columns) {
        D_ASSERT(!column.identifier.IsNull());
        D_ASSERT(column.identifier.type().id() == LogicalTypeId::INTEGER);
      }
#endif

      // we have expected types: create a map of field_id -> column index
      FieldIdMapper field_id_map(local_columns);
      return CreateColumnMappingByMapper(field_id_map);
    }
    default: {
      throw InternalException("Unsupported MultiFileColumnMappingMode type");
    }
  }
}

static std::unique_ptr<Expression> GetFilterExpression(
  const TableFilter& filter);

bool EvaluateTableFilterAgainstConstant(ClientContext& context,
                                        const TableFilter& filter,
                                        const Value& constant) {
  auto expression = GetFilterExpression(filter);
  return ExpressionFilter(std::move(expression))
    .EvaluateWithConstant(context, constant);
}

bool MultiFileColumnMapper::EvaluateFilterAgainstConstant(
  const TableFilter& filter, const Value& constant) {
  return EvaluateTableFilterAgainstConstant(context, filter, constant);
}

Value MultiFileColumnMapper::GetConstantValue(
  MultiFileGlobalIndex global_index) {
  auto global_column_id = global_column_ids[global_index].GetPrimaryIndex();
  auto& expr = reader_data.expressions[global_index];
  if (expr->IsFoldable()) {
    return ExpressionExecutor::EvaluateScalar(context, *expr);
  }
  for (idx_t i = 0; i < reader_data.constant_map.size(); i++) {
    auto& constant_map_entry =
      reader_data.constant_map[MultiFileConstantMapIndex(i)];
    if (constant_map_entry.column_idx == global_index) {
      return constant_map_entry.value;
    }
  }
  auto& global_column = global_columns[global_column_id];
  throw InternalException(
    "Column %s is not present in the file, but no constant_map entry exists "
    "for it!",
    global_column.name);
}

ReaderInitializeType MultiFileColumnMapper::EvaluateConstantFilters(
  ResultColumnMapping& mapping,
  std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>>&
    remaining_filters) {
  if (!global_filters) {
    return ReaderInitializeType::INITIALIZED;
  }
  auto& global_to_local = mapping.global_to_local;
  for (auto& it : *global_filters) {
    MultiFileGlobalIndex global_index(it.GetIndex());
    auto& global_filter = it.Filter();

    auto local_it = global_to_local.find(global_index);
    if (local_it != global_to_local.end()) {
      //! File has this column, filter needs to be evaluated later
      remaining_filters.emplace(global_index, global_filter);
      continue;
    }

    //! FIXME: this does not check for filters against struct fields that are
    //! not present in the file
    auto constant_value = GetConstantValue(global_index);
    if (!EvaluateFilterAgainstConstant(global_filter, constant_value)) {
      return ReaderInitializeType::SKIP_READING_FILE;
    }
  }
  return ReaderInitializeType::INITIALIZED;
}

static std::unique_ptr<Expression> CreateReferenceExpression(
  const LogicalType& type) {
  return std::make_unique<BoundReferenceExpression>(type, 0ULL);
}

static std::unique_ptr<Expression> GetFilterExpression(
  const TableFilter& filter) {
  auto& expr_filter =
    ExpressionFilter::GetExpressionFilter(filter, "GetFilterExpression");
  return expr_filter.expr->Copy();
}

static bool TryCastConstant(Value& constant, const LogicalType& local_type) {
  const auto kept = GetCastFidelity(local_type, constant.type());
  if (kept != CastFidelity::Value && kept != CastFidelity::ValueOrError) {
    return false;
  }
  auto local_constant =
    BoundCastExpression::TryInvertConstant(local_type, constant);
  if (!local_constant) {
    return false;
  }
  constant = std::move(*local_constant);
  return true;
}

struct RewrittenMappedExpression {
  std::unique_ptr<Expression> expr;
  const MultiFileIndexMapping* mapping = nullptr;
  const LogicalType* type = nullptr;
};

static RewrittenMappedExpression RewriteMappedValueExpression(
  const Expression& expr, const MultiFileIndexMapping& mapping,
  const LogicalType& target_type) {
  StackDepth::Check();
  RewrittenMappedExpression result;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_REF:
      result.expr = CreateReferenceExpression(target_type);
      result.mapping = &mapping;
      result.type = &target_type;
      return result;
    case ExpressionClass::BOUND_FUNCTION: {
      auto& func = downCast<BoundFunctionExpression>(expr);
      idx_t child_idx;
      if (!TryGetStructExtractChildIndex(func, child_idx)) {
        return result;
      }
      auto child_result = RewriteMappedValueExpression(*func.GetChildren()[0],
                                                       mapping, target_type);
      if (!child_result.expr || !child_result.mapping || !child_result.type ||
          child_result.type->id() != LogicalTypeId::STRUCT) {
        return result;
      }
      auto entry = child_result.mapping->child_mapping.find(
        MultiFileGlobalIndex(child_idx));
      if (entry == child_result.mapping->child_mapping.end()) {
        return result;
      }
      auto& local_mapping = *entry->second;
      auto local_child_idx = local_mapping.index.GetIndex();
      result.expr = ExtractField(std::move(child_result.expr), local_child_idx);
      result.mapping = &local_mapping;
      result.type =
        &StructType::GetChildType(*child_result.type, local_child_idx);
      return result;
    }
    default:
      return result;
  }
}

static std::unique_ptr<Expression> RewriteDynamicFilterExpression(
  const std::shared_ptr<DynamicFilterData>& filter_data,
  const LogicalType& target_type) {
  auto constant = filter_data ? filter_data->Constant().Newest() : std::nullopt;
  if (!constant || !TryCastConstant(*constant, target_type)) {
    return nullptr;
  }
  return BoundComparisonExpression::Create(
    filter_data->comparison_type, CreateReferenceExpression(target_type),
    std::make_unique<BoundConstantExpression>(std::move(*constant)));
}

static std::unique_ptr<Expression> TryCastFilterExpression(
  const Expression& expr, const MultiFileIndexMapping& mapping,
  const LogicalType& target_type) {
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::BOUND_FUNCTION: {
      auto& func = downCast<BoundFunctionExpression>(expr);
      const auto& children = func.GetChildren();
      const bool is_applied_to_column =
        children.size() == 1 &&
        children.front()->GetExpressionClass() == ExpressionClass::BOUND_REF;
      if (ExpressionFilter::IsRootOptionalExpression(expr)) {
        if (!is_applied_to_column) {
          return nullptr;
        }
        auto optional_child = ExpressionFilter::GetOptionalFilterChild(expr);
        auto child_expr =
          optional_child
            ? TryCastFilterExpression(*optional_child, mapping, target_type)
            : nullptr;
        if (optional_child && !child_expr) {
          return nullptr;
        }
        if (func.Function().GetName() == OptionalFilterScalarFun::NAME) {
          return CreateOptionalFilterExpression(std::move(child_expr),
                                                target_type);
        }
        if (!func.BindInfo()) {
          return CreateSelectivityOptionalFilterExpression(
            std::move(child_expr), target_type, 0.5f, idx_t(6));
        }
        auto& data =
          downCast<SelectivityOptionalFilterFunctionData>(*func.BindInfo());
        return CreateSelectivityOptionalFilterExpression(
          std::move(child_expr), target_type, data.selectivity_threshold,
          data.n_vectors_to_check);
      }
      if (func.Function().GetName() == DynamicFilterScalarFun::NAME) {
        if (!func.BindInfo() || !is_applied_to_column) {
          return nullptr;
        }
        auto& data = downCast<DynamicFilterFunctionData>(*func.BindInfo());
        return RewriteDynamicFilterExpression(data.filter_data, target_type);
      }
      if (!BoundComparisonExpression::IsComparison(expr)) {
        return nullptr;
      }
      auto& comparison = downCast<BoundFunctionExpression>(expr);
      auto& left = BoundComparisonExpression::Left(comparison);
      auto& right = BoundComparisonExpression::Right(comparison);
      if (right.GetExpressionType() != ExpressionType::VALUE_CONSTANT) {
        return nullptr;
      }
      auto lhs = RewriteMappedValueExpression(left, mapping, target_type);
      if (!lhs.expr || !lhs.type || lhs.type->IsNested()) {
        return nullptr;
      }
      auto constant = downCast<BoundConstantExpression>(right).GetValue();
      if (!TryCastConstant(constant, *lhs.type)) {
        return nullptr;
      }
      return BoundComparisonExpression::Create(
        comparison.GetExpressionType(), std::move(lhs.expr),
        std::make_unique<BoundConstantExpression>(std::move(constant)));
    }
    case ExpressionClass::BOUND_CONJUNCTION: {
      auto& conjunction = downCast<BoundConjunctionExpression>(expr);
      auto result = std::make_unique<BoundConjunctionExpression>(
        conjunction.GetExpressionType());
      for (auto& child : conjunction.GetChildren()) {
        auto rewritten_child =
          TryCastFilterExpression(*child, mapping, target_type);
        if (!rewritten_child) {
          return nullptr;
        }
        result->GetChildrenMutable().push_back(std::move(rewritten_child));
      }
      return std::move(result);
    }
    case ExpressionClass::BOUND_OPERATOR: {
      auto& op = downCast<BoundOperatorExpression>(expr);
      switch (op.GetExpressionType()) {
        case ExpressionType::OPERATOR_IS_NULL:
        case ExpressionType::OPERATOR_IS_NOT_NULL: {
          if (op.GetChildren().size() != 1) {
            return nullptr;
          }
          auto child = RewriteMappedValueExpression(*op.GetChildren()[0],
                                                    mapping, target_type);
          if (!child.expr) {
            return nullptr;
          }
          auto result = std::make_unique<BoundOperatorExpression>(
            op.GetExpressionType(), op.GetReturnType());
          result->GetChildrenMutable().push_back(std::move(child.expr));
          return std::move(result);
        }
        case ExpressionType::COMPARE_IN: {
          if (op.GetChildren().empty()) {
            return nullptr;
          }
          auto lhs = RewriteMappedValueExpression(*op.GetChildren()[0], mapping,
                                                  target_type);
          if (!lhs.expr || !lhs.type || lhs.type->IsNested()) {
            return nullptr;
          }
          auto result = std::make_unique<BoundOperatorExpression>(
            op.GetExpressionType(), op.GetReturnType());
          result->GetChildrenMutable().push_back(std::move(lhs.expr));
          for (idx_t i = 1; i < op.GetChildren().size(); i++) {
            if (op.GetChildren()[i]->GetExpressionType() !=
                ExpressionType::VALUE_CONSTANT) {
              return nullptr;
            }
            auto constant =
              downCast<BoundConstantExpression>(*op.GetChildren()[i])
                .GetValue();
            if (!TryCastConstant(constant, *lhs.type)) {
              return nullptr;
            }
            result->GetChildrenMutable().push_back(
              std::make_unique<BoundConstantExpression>(std::move(constant)));
          }
          return std::move(result);
        }
        default:
          return nullptr;
      }
    }
    case ExpressionClass::BOUND_CONSTANT:
      return expr.Copy();
    default:
      return nullptr;
  }
}

static std::unique_ptr<TableFilter> TryCastTableFilter(
  const TableFilter& global_filter, MultiFileIndexMapping& mapping,
  const LogicalType& target_type) {
  auto filter_expression = GetFilterExpression(global_filter);
  auto rewritten_expr =
    TryCastFilterExpression(*filter_expression, mapping, target_type);
  if (!rewritten_expr) {
    return nullptr;
  }
  return std::make_unique<ExpressionFilter>(std::move(rewritten_expr));
}

static bool IsNullCheck(const Expression& expr) {
  return expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ||
         expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NOT_NULL;
}

static idx_t StartIndexAtZero(std::unique_ptr<Expression>& root_expr) {
  std::map<idx_t, std::vector<std::reference_wrapper<BoundReferenceExpression>>>
    reference_map;

  //! First gather all references, sorted by their index
  ExpressionIterator::VisitExpressionMutable<BoundReferenceExpression>(
    root_expr, [&reference_map](BoundReferenceExpression& ref,
                                std::unique_ptr<Expression>& expr) {
      reference_map[ref.Index()].push_back(ref);
    });
  idx_t new_index = 0;
  //! Then assign all the references a new index, starting at 0
  for (auto& [_, references] : reference_map) {
    auto index = new_index++;
    for (auto& ref : references) {
      ref.get().IndexMutable() = index;
    }
  }
  return new_index;
}

std::unique_ptr<TableFilterSet> MultiFileColumnMapper::CreateFilters(
  std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>>& filters,
  ResultColumnMapping& mapping) {
  if (filters.empty()) {
    return nullptr;
  }
  auto& reader = *reader_data.reader;
  auto& global_to_local = mapping.global_to_local;
  auto result = std::make_unique<TableFilterSet>();
  std::map<idx_t, MultiFileGlobalIndex> local_to_global;
  std::vector<std::unique_ptr<Expression>> remaining_filters;

  for (auto& it : filters) {
    auto& global_index = it.first;
    auto& global_filter = downCast<ExpressionFilter>(it.second.get());

    auto local_it = global_to_local.find(global_index);
    if (local_it == global_to_local.end()) {
      throw InternalException(
        "Error in 'EvaluateConstantFilters', this filter should not end up in "
        "CreateFilters!");
    }
    auto& map_entry = local_it->second;
    auto local_id = MultiFileLocalIndex(map_entry.mapping.index.GetIndex());
    auto& local_type = map_entry.local_type;

    std::unique_ptr<TableFilter> local_filter;
    switch (map_entry.filter_conversion) {
      case FilterConversionType::COPY_DIRECTLY:
        // no conversion required - just copy the filter
        local_filter = global_filter.Copy();
        break;
      case FilterConversionType::CAST_FILTER:
        // types are different - try to convert
        local_filter =
          TryCastTableFilter(global_filter, map_entry.mapping, local_type);
        break;
      case FilterConversionType::CAST_NULL_CHECK:
        if (IsNullCheck(*global_filter.expr)) {
          local_filter =
            TryCastTableFilter(global_filter, map_entry.mapping, local_type);
        }
        break;
      default:
        // we need to execute the filter globally
        break;
    }
    if (local_filter) {
      // succeeded in casting - push the local filter
      result->SetFilterByColumnIndex(local_id, std::move(local_filter));
    } else if (!reader.UseExpressionMap()) {
      remaining_filters.push_back(global_filter.ToExpression(
        *reader_data.expressions[global_index.GetIndex()]));
      continue;
    } else {
      // failed to cast - copy the global filter and evaluate the conversion
      // expression in the reader
      result->SetFilterByColumnIndex(local_id, global_filter.Copy());

      // add the expression to the expression map - we are now evaluating this
      // inside the reader directly we need to set the index of the references
      // inside the expression to 0
      auto& expr = reader_data.expressions[global_index.GetIndex()];
      auto unique_ref_count = StartIndexAtZero(expr);
      auto expression_type = expr->GetReturnType();

      std::vector<ColumnIndex> expression_column_indexes;
      for (idx_t i = 0; i < unique_ref_count; i++) {
        auto index = local_id + i;
        expression_column_indexes.push_back(reader.column_indexes[index]);
      }
      reader.expression_map.emplace(
        ProjectionIndex(local_id.GetIndex()),
        BaseFileReaderExpression(std::move(expr), expression_column_indexes));

      // reset the expression - since we are evaluating it in the reader we can
      // just reference it
      expr = std::make_unique<BoundReferenceExpression>(
        std::move(expression_type), local_id);
    }
    local_to_global.emplace(local_id, global_index);
  }
  reader.filter_global_indices.clear();
  reader.filter_global_indices.reserve(local_to_global.size());
  for (auto& p : local_to_global) {
    reader.filter_global_indices.push_back(p.second);
  }
  if (!remaining_filters.empty()) {
    reader_data.remaining_filter = BoundConjunctionExpression::Create(
      ExpressionType::CONJUNCTION_AND, std::move(remaining_filters));
  }
  return result->HasFilters() ? std::move(result) : nullptr;
}

ReaderInitializeType MultiFileColumnMapper::CreateMapping(
  MultiFileColumnMappingMode mapping_mode) {
  // copy global columns and inject any different defaults
  auto result = CreateColumnMapping(mapping_mode);
  //! Evaluate the filters against the column(s) that are constant for this file
  //! (not present in the local schema) If any of these fail, the file can be
  //! skipped entirely
  std::map<MultiFileGlobalIndex, std::reference_wrapper<TableFilter>>
    remaining_filters;
  auto evaluate_result = EvaluateConstantFilters(result, remaining_filters);
  if (evaluate_result == ReaderInitializeType::SKIP_READING_FILE) {
    return ReaderInitializeType::SKIP_READING_FILE;
  }

  reader_data.reader->filters = CreateFilters(remaining_filters, result);

  // for any remaining casts - push them as expressions
  return ReaderInitializeType::INITIALIZED;
}

}  // namespace duckdb
