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

#include "iresearch/types/name/quoting.hpp"
#include "iresearch/types/statistics/struct.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/struct/functions.hpp"
#include "server/function/scalar/struct/utils.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/parameter.hpp"

namespace duckdb {
namespace {

struct RemapColumnInfo {
  optional_idx index;
  optional_idx default_index;
  bool is_nested = false;
  std::vector<RemapColumnInfo> child_remap_info;

  bool operator==(const RemapColumnInfo& rhs) const = default;
};

struct RemapStructBindData : public FunctionData {
  explicit RemapStructBindData(std::vector<RemapColumnInfo> remap_info_p)
    : remap_info(std::move(remap_info_p)) {}

  std::vector<RemapColumnInfo> remap_info;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<RemapStructBindData>(remap_info);
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<RemapStructBindData>(other_p);
    return remap_info == other.remap_info;
  }
};

void RemapNested(Vector& input, Vector& default_vector, Vector& result,
                 idx_t result_size,
                 std::span<const RemapColumnInfo> remap_info);

static void KeepValidRows(Vector& vector, const ValidityMask& rows,
                          idx_t count) {
  FlatVector::ValidityMutable(vector).Combine(rows, count);
  if (vector.GetType().InternalType() == PhysicalType::STRUCT) {
    for (auto& entry : StructVector::GetEntries(vector)) {
      KeepValidRows(entry, rows, count);
    }
  }
}

void RemapChildVectors(
  const Vector& result,
  std::span<const std::reference_wrapper<Vector>> input_vectors,
  std::span<const std::reference_wrapper<Vector>> result_vectors,
  std::span<const RemapColumnInfo> remap_info, Vector& default_vector,
  const bool has_top_level_null, idx_t count) {
  // set up the correct vector references
  for (idx_t i = 0; i < remap_info.size(); i++) {
    auto& remap = remap_info[i];
    if (remap.is_nested) {
      // nested remap - recurse
      std::reference_wrapper<Vector> child_default = default_vector;
      if (remap.default_index.IsValid()) {
        auto& defaults = StructVector::GetEntries(default_vector);
        child_default = defaults[remap.default_index.GetIndex()];
      }
      auto& target = result_vectors[i].get();
      if (remap.index.IsValid()) {
        RemapNested(input_vectors[remap.index.GetIndex()], child_default,
                    target, count, remap.child_remap_info);
        continue;
      }
      if (ConstantVector::IsNull(child_default)) {
        ValidityMask no_rows(count);
        no_rows.SetAllInvalid(count);
        KeepValidRows(target, no_rows, count);
        continue;
      }
      RemapNested(child_default, child_default, target, count,
                  remap.child_remap_info);
      target.Flatten();
      if (has_top_level_null) {
        KeepValidRows(target, FlatVector::Validity(result), count);
      }
      continue;
    }
    // primitive type remap
    if (remap.default_index.IsValid()) {
      auto& defaults = StructVector::GetEntries(default_vector);
      result_vectors[i].get().Slice(defaults[remap.default_index.GetIndex()], 0,
                                    count);
      if (result_vectors[i].get().GetVectorType() !=
          VectorType::CONSTANT_VECTOR) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INTERNAL_ERROR),
          ERR_MSG("Default value in remap struct must be a constant"));
      }
      bool default_is_null = ConstantVector::IsNull(result_vectors[i]);
      result_vectors[i].get().Flatten();
      if (has_top_level_null && !default_is_null) {
        // if we have any top-level NULL values and the default value is not
        // NULL, we need to propagate the NULL values to the default value
        KeepValidRows(result_vectors[i], FlatVector::Validity(result), count);
      }
    } else {
      result_vectors[i].get().Reference(input_vectors[remap.index.GetIndex()]);
    }
  }
}

//! Copy the list_entry_t values from the input vector into the result,
//! preserving top-level validity Returns false if the input is a constant NULL
//! - in that case the result is set to a constant NULL
bool CopyListEntries(Vector& input, Vector& result, idx_t result_size) {
  bool is_constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;
  if (is_constant && ConstantVector::IsNull(input)) {
    ConstantVector::SetNull(result, count_t(result_size));
    return false;
  }
  auto writer = FlatVector::Writer<list_entry_t>(result, result_size);
  if (is_constant) {
    // broadcast the single list entry over all result rows
    auto list_entry = *ConstantVector::GetData<list_entry_t>(input);
    for (idx_t i = 0; i < result_size; i++) {
      writer.WriteValue(list_entry);
    }
    return true;
  }
  for (const auto entry : input.Values<list_entry_t>()) {
    if (entry.IsValid()) {
      writer.WriteValue(entry.GetValueUnsafe());
    } else {
      writer.WriteNull();
    }
  }
  return true;
}

void RemapMap(Vector& input, Vector& default_vector, Vector& result,
              idx_t result_size, std::span<const RemapColumnInfo> remap_info) {
  auto& input_key_vector = MapVector::GetKeys(input);
  auto& input_value_vector = MapVector::GetValues(input);

  auto& result_key_vector = MapVector::GetKeys(result);
  auto& result_value_vector = MapVector::GetValues(result);
  auto list_size = ListVector::GetListSize(input);
  ListVector::Reserve(result, list_size);
  ListVector::SetListSize(result, list_size);

  // copy over the list_entry_t values from the input vector, preserving
  // top-level validity
  if (!CopyListEntries(input, result, result_size)) {
    return;
  }
  // set up the correct vector references
  D_ASSERT(remap_info.size() == 2);

  //! Build up the inputs for remapping the children of the map
  std::reference_wrapper<Vector> input_vectors[] = {input_key_vector,
                                                    input_value_vector};
  std::reference_wrapper<Vector> result_vectors[] = {result_key_vector,
                                                     result_value_vector};

  RemapChildVectors(result, input_vectors, result_vectors, remap_info,
                    default_vector, false, list_size);
}

void RemapList(Vector& input, Vector& default_vector, Vector& result,
               idx_t result_size, std::span<const RemapColumnInfo> remap_info) {
  auto& input_vector = ListVector::GetChildMutable(input);
  auto& result_vector = ListVector::GetChildMutable(result);
  auto list_size = ListVector::GetListSize(input);
  ListVector::Reserve(result, list_size);
  ListVector::SetListSize(result, list_size);

  // copy over the list_entry_t values from the input vector, preserving
  // top-level validity
  if (!CopyListEntries(input, result, result_size)) {
    return;
  }

  //! Build up the input for remapping the child of the list
  std::reference_wrapper<Vector> input_vectors[] = {input_vector};
  std::reference_wrapper<Vector> result_vectors[] = {result_vector};

  RemapChildVectors(result, input_vectors, result_vectors, remap_info,
                    default_vector, false, list_size);
}

void RemapStruct(Vector& input, Vector& default_vector, Vector& result,
                 idx_t result_size,
                 std::span<const RemapColumnInfo> remap_info) {
  auto& input_child_vectors = StructVector::GetEntries(input);
  auto& result_child_vectors = StructVector::GetEntries(result);
  if (result_child_vectors.size() != remap_info.size()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Remap info unaligned in remap struct"));
  }
  bool has_top_level_null = false;
  // copy over the NULL values from the input vector
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    if (ConstantVector::IsNull(input)) {
      ConstantVector::SetNull(result, count_t(result_size));
      return;
    }
  } else {
    auto validity_entries = input.Validity();
    if (validity_entries.CanHaveNull()) {
      auto& result_validity = FlatVector::ValidityMutable(result);
      for (idx_t i = 0; i < result_size; i++) {
        if (!validity_entries.IsValid(i)) {
          result_validity.SetInvalid(i);
        }
      }
      has_top_level_null = result_validity.CanHaveNull();
    }
  }

  //! Build up the input for remapping the children of the struct
  std::vector<std::reference_wrapper<Vector>> input_vectors{
    std::from_range, input_child_vectors};

  std::vector<std::reference_wrapper<Vector>> result_vectors{
    std::from_range, result_child_vectors};

  RemapChildVectors(result, input_vectors, result_vectors, remap_info,
                    default_vector, has_top_level_null, result_size);
}

void RemapNested(Vector& input, Vector& default_vector, Vector& result,
                 idx_t result_size,
                 std::span<const RemapColumnInfo> remap_info) {
  auto& source_type = input.GetType();
  D_ASSERT(HasMappedChildren(source_type));
  switch (source_type.id()) {
    case LogicalTypeId::STRUCT:
      return RemapStruct(input, default_vector, result, result_size,
                         remap_info);
    case LogicalTypeId::LIST:
      return RemapList(input, default_vector, result, result_size, remap_info);
    case LogicalTypeId::MAP:
      return RemapMap(input, default_vector, result, result_size, remap_info);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INTERNAL_ERROR),
        ERR_MSG("Can't RemapNested for type '", source_type.ToString(), "'"));
  }
}

void RemapStructFunction(DataChunk& args, ExpressionState& state,
                         Vector& result) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<RemapStructBindData>(*func_expr.BindInfo());

  auto& input = args.data[0];

  RemapNested(input, args.data[3], result, args.size(), info.remap_info);
}
struct RemapIndex {
  idx_t index;
  LogicalType type;
  std::unique_ptr<identifier_map_t<RemapIndex>> child_map;

  static identifier_map_t<RemapIndex> GetMap(const LogicalType& type) {
    identifier_map_t<RemapIndex> result;
    switch (type.id()) {
      case LogicalTypeId::STRUCT: {
        auto& children = StructType::GetChildTypes(type);
        for (idx_t child_idx = 0; child_idx < children.size(); child_idx++) {
          auto& child = children[child_idx];
          result.emplace(child.first, GetIndex(child_idx, child.second));
        }
        break;
      }
      case LogicalTypeId::LIST: {
        auto& child = ListType::GetChildType(type);
        result.emplace("list", GetIndex(0, child));
        break;
      }
      case LogicalTypeId::MAP: {
        auto& key = MapType::KeyType(type);
        auto& value = MapType::ValueType(type);
        result.emplace("key", GetIndex(0, key));
        result.emplace("value", GetIndex(1, value));
        break;
      }
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                        ERR_MSG("Can't remap type ", type.ToString()));
    }
    return result;
  }

  static RemapIndex GetIndex(idx_t idx, const LogicalType& type) {
    RemapIndex index;
    index.index = idx;
    index.type = type;
    if (HasMappedChildren(type)) {
      index.child_map =
        std::make_unique<identifier_map_t<RemapIndex>>(GetMap(type));
    }
    return index;
  }
};

struct RemapEntry {
  optional_idx index;
  optional_idx default_index;
  LogicalType target_type;
  std::unique_ptr<identifier_map_t<RemapEntry>> child_remaps;

  static void PerformRemap(const Identifier& remap_target,
                           const Value& remap_val,
                           identifier_map_t<RemapIndex>& source_map,
                           identifier_map_t<RemapIndex>& target_map,
                           identifier_map_t<RemapEntry>& result,
                           const LogicalType& parent_type) {
    std::string remap_source;
    Value struct_val;
    if (remap_val.type().id() == LogicalTypeId::VARCHAR) {
      remap_source = remap_val.ToString();
    } else if (StructType::IsStruct(remap_val.type())) {
      // the remap spec is a (source_name, nested_spec) pair, built as an
      // unnamed TUPLE
      if (remap_val.type().id() != LogicalTypeId::TUPLE) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Remap keys for remap_struct needs to be an unnamed struct"));
      }
      auto& children = StructValue::GetChildren(remap_val);
      if (children.size() != 2) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Remap keys for remap_struct needs to have two children"));
      }
      if (children[0].type().id() != LogicalTypeId::VARCHAR ||
          !StructType::IsStruct(children[1].type())) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Remap keys for remap_struct need to be varchar and struct"));
      }
      remap_source = children[0].ToString();
      struct_val = children[1];
    } else {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Remap keys for remap_struct needs to be a string or struct"));
    }

    // find the source index
    auto entry = source_map.find(remap_source);
    if (entry == source_map.end() && parent_type.id() == LogicalTypeId::LIST) {
      // A LIST has exactly one child, which GetMap canonically keys as "list".
      // Some producers carry the physical child name instead (e.g. the
      // multi-file reader for Parquet files whose repeated group is named
      // "array" for parquet-avro/Hive or "bag" for Spark legacy). The mapping
      // is unambiguous for a LIST, so fall back to the canonical "list" child.
      entry = source_map.find("list");
    }
    if (entry == source_map.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Source value ", remap_source, " not found"));
    }
    auto target_entry = target_map.find(remap_target);
    if (target_entry == target_map.end()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
                      ERR_MSG("Target value ", remap_target.GetIdentifierName(),
                              " not found"));
    }

    auto& source_type = entry->second.type;
    auto& target_type = target_entry->second.type;

    bool source_is_nested = HasMappedChildren(source_type);
    bool target_is_nested = HasMappedChildren(target_type) &&
                            (source_is_nested || !target_type.IsNamed());
    RemapEntry remap;
    remap.index = entry->second.index;
    remap.target_type = target_entry->second.type;
    const bool target_is_whole =
      target_type.IsNested() && !HasMappedChildren(target_type);
    if (struct_val.IsNull() &&
        (source_type.id() == LogicalTypeId::SQLNULL || target_is_whole)) {
      // NULL can be cast directly to a nested type without remapping its
      // children.
      result.emplace(remap_target, std::move(remap));
      return;
    }
    if (source_is_nested || target_is_nested || !struct_val.IsNull()) {
      if (source_type.id() != target_type.id()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_CANNOT_COERCE),
          ERR_MSG("Can't change source type (", source_type.ToString(),
                  ") to target type (", target_type.ToString(),
                  "), type conversion not allowed"));
      }
      if (!struct_val.IsNull()) {
        // this is a struct - we actually need all 3 of these to be true (or
        // none of them to be true)
        if (!source_is_nested || !target_is_nested || struct_val.IsNull()) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
            ERR_MSG("Found a struct value (", struct_val.ToString(),
                    ") as a remap, this is only expected for a nested type, "
                    "source type is '",
                    entry->second.type.ToString(), "', target type is '",
                    target_entry->second.type.ToString(), "'"));
        }
        remap.child_remaps = std::make_unique<identifier_map_t<RemapEntry>>();
        auto& remap_types = StructType::GetChildTypes(struct_val.type());
        auto& remap_values = StructValue::GetChildren(struct_val);
        for (idx_t child_idx = 0; child_idx < remap_types.size(); child_idx++) {
          PerformRemap(remap_types[child_idx].first, remap_values[child_idx],
                       *entry->second.child_map,
                       *target_entry->second.child_map, *remap.child_remaps,
                       source_type);
        }
      }
    }
    result.emplace(remap_target, std::move(remap));
  }

  static void HandleDefault(idx_t default_idx,
                            const std::string& default_target,
                            const LogicalType& default_type,
                            identifier_map_t<RemapIndex>& target_map,
                            identifier_map_t<RemapEntry>& result) {
    auto entry = target_map.find(default_target);
    if (entry == target_map.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
        ERR_MSG("Default value ", default_target, " not found for remap"));
    }
    auto& target_type = entry->second.type;

    RemapEntry remap;
    remap.default_index = default_idx;
    if (default_type.id() == LogicalTypeId::STRUCT) {
      // nested remap - recurse
      if (!HasMappedChildren(target_type)) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                        ERR_MSG("Default value is a struct - target value "
                                "should be a nested type, is '",
                                target_type.ToString(), "'"));
      }
      // add to the map at this level only if it does not yet exist
      auto result_entry = result.find(default_target);
      if (result_entry == result.end()) {
        if (target_type.id() != LogicalTypeId::STRUCT) {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
            ERR_MSG("Default value ", default_target,
                    " fills in fields of the elements of a ",
                    target_type.ToString(),
                    " - the target value needs a source for these elements"));
        }
        result.emplace(default_target, std::move(remap));
        result_entry = result.find(default_target);
        result_entry->second.child_remaps =
          std::make_unique<identifier_map_t<RemapEntry>>();
      } else {
        // the entry exists - add the default index
        result_entry->second.default_index = default_idx;
      }
      if (!result_entry->second.child_remaps || !entry->second.child_map) {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("No child remaps found"));
      }
      auto& child_types = StructType::GetChildTypes(default_type);
      for (idx_t child_idx = 0; child_idx < child_types.size(); child_idx++) {
        auto& child_default = child_types[child_idx];
        HandleDefault(child_idx, child_default.first.GetIdentifierName(),
                      child_default.second, *entry->second.child_map,
                      *result_entry->second.child_remaps);
      }
      return;
    }
    // non-nested type - add it to the map
    if (default_type != target_type) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
        ERR_MSG("Default key ", default_target, " does not match target type ",
                target_type.ToString(), " - add a cast"));
    }
    auto added = result.emplace(default_target, std::move(remap));
    if (!added.second) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("Duplicate value provided for target ", default_target));
    }
  }

  static std::vector<RemapColumnInfo> ConstructMapFromChildren(
    std::span<const std::pair<Identifier, LogicalType>> target_children,
    const identifier_map_t<RemapEntry>& remap_map) {
    std::vector<RemapColumnInfo> result;
    for (const auto& [target_name, child_type] : target_children) {
      auto entry = remap_map.find(target_name);
      if (entry == remap_map.end()) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Missing target value ",
                  SQLQuotedIdentifier::ToString(target_name), " for remap"));
      }
      RemapColumnInfo info;
      info.index = entry->second.index;
      info.default_index = entry->second.default_index;
      if (HasMappedChildren(child_type) && entry->second.child_remaps) {
        // type is nested and a mapping for it is given - recurse
        info.is_nested = true;
        info.child_remap_info =
          ConstructMap(child_type, *entry->second.child_remaps);
      }
      result.push_back(std::move(info));
    }
    return result;
  }

  static std::vector<RemapColumnInfo> ConstructMap(
    const LogicalType& type, const identifier_map_t<RemapEntry>& remap_map) {
    D_ASSERT(HasMappedChildren(type));
    switch (type.id()) {
      case LogicalTypeId::STRUCT: {
        auto& target_children = StructType::GetChildTypes(type);
        return ConstructMapFromChildren(target_children, remap_map);
      }
      case LogicalTypeId::LIST: {
        auto& child_type = ListType::GetChildType(type);
        child_list_t<LogicalType> target_children;
        target_children.emplace_back("list", child_type);
        return ConstructMapFromChildren(target_children, remap_map);
      }
      case LogicalTypeId::MAP: {
        auto& key_type = MapType::KeyType(type);
        auto& value_type = MapType::ValueType(type);
        child_list_t<LogicalType> target_children;
        target_children.emplace_back("key", key_type);
        target_children.emplace_back("value", value_type);
        return ConstructMapFromChildren(target_children, remap_map);
      }
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Can't ConstructMap for type '", type.ToString(), "'"));
    }
  }

  static child_list_t<LogicalType> RemapCastChildren(
    std::span<const std::pair<Identifier, LogicalType>> source_children,
    const identifier_map_t<RemapEntry>& remap_map,
    const irs::containers::FlatHashMap<idx_t, std::string>& source_name_map) {
    child_list_t<LogicalType> new_source_children;
    for (idx_t source_idx = 0; source_idx < source_children.size();
         source_idx++) {
      auto& child_name = source_children[source_idx].first;
      auto& child_type = source_children[source_idx].second;
      auto entry = source_name_map.find(source_idx);
      if (entry != source_name_map.end()) {
        auto remap_entry = remap_map.find(entry->second);
        D_ASSERT(remap_entry != remap_map.end());
        // this entry is remapped - fetch the target type
        if (HasMappedChildren(child_type) && remap_entry->second.child_remaps) {
          // type is nested and a mapping for it is given - recurse
          new_source_children.emplace_back(
            child_name,
            RemapCast(child_type, *remap_entry->second.child_remaps));
        } else {
          new_source_children.emplace_back(child_name,
                                           remap_entry->second.target_type);
        }
      } else {
        // entry is not remapped - keep the original type
        new_source_children.push_back(source_children[source_idx]);
      }
    }
    return new_source_children;
  }

  static LogicalType RemapCast(const LogicalType& type,
                               const identifier_map_t<RemapEntry>& remap_map) {
    irs::containers::FlatHashMap<idx_t, std::string> source_name_map;
    for (auto& entry : remap_map) {
      if (entry.second.index.IsValid()) {
        source_name_map.emplace(entry.second.index.GetIndex(), entry.first);
      }
    }

    child_list_t<LogicalType> source_children;
    switch (type.id()) {
      case LogicalTypeId::STRUCT:
        source_children = StructType::GetChildTypes(type);
        break;
      case LogicalTypeId::LIST:
        source_children.emplace_back("list", ListType::GetChildType(type));
        break;
      case LogicalTypeId::MAP:
        source_children.emplace_back("key", MapType::KeyType(type));
        source_children.emplace_back("value", MapType::ValueType(type));
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
          ERR_MSG("Can't RemapCast for type '", type.ToString(), "'"));
    }
    return LogicalType::ConstructNestedType(
      type, RemapCastChildren(source_children, remap_map, source_name_map));
  }
};

std::unique_ptr<FunctionData> RemapStructBind(BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(arguments.size() == 4);
  for (idx_t arg_idx = 0; arg_idx < 3; arg_idx++) {
    auto& arg = arguments[arg_idx];
    if (arg->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
      throw irs::ParameterNotResolved{};
    }
    if (arg->GetReturnType().id() == LogicalTypeId::SQLNULL && arg_idx == 2) {
      // remap target can be NULL
      continue;
    }
    if (StructType::IsStruct(arg->GetReturnType()) &&
        StructType::IsUnnamed(arg->GetReturnType())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("Struct remap can only remap named structs"));
    }
    if (!HasMappedChildren(arg->GetReturnType())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("Struct remap can only remap nested types, not '",
                              arg->GetReturnType().ToString(), "'"));
    }
  }
  auto& from_type = arguments[0]->GetReturnType();
  auto& to_type = arguments[1]->GetReturnType();

  auto& defaults = arguments[3];
  if (defaults->GetReturnType().id() != LogicalTypeId::SQLNULL &&
      !StructType::IsStruct(defaults->GetReturnType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("The defaults provided to 'remap_struct' should be "
                            "of type STRUCT if they're not NULL"));
  }
  if (StructType::IsStruct(defaults->GetReturnType()) &&
      StructType::IsUnnamed(defaults->GetReturnType())) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("The defaults have to be either NULL or a named "
                            "STRUCT, not an unnamed struct"));
  }

  if ((HasMappedChildren(from_type) || HasMappedChildren(to_type)) &&
      from_type.id() != to_type.id()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CANNOT_COERCE),
                    ERR_MSG("Can't change source type (", from_type.ToString(),
                            ") to target type (", to_type.ToString(),
                            "), type conversion not allowed"));
  }

  Value remap_val = input.GetConstant(2);
  auto source_map = RemapIndex::GetMap(from_type);
  auto target_map = RemapIndex::GetMap(to_type);

  // (recursively) generate the remap entries
  identifier_map_t<RemapEntry> remap_map;
  if (!remap_val.IsNull()) {
    auto& remap_types =
      StructType::GetChildTypes(arguments[2]->GetReturnType());
    auto& remap_values = StructValue::GetChildren(remap_val);
    for (idx_t remap_idx = 0; remap_idx < remap_values.size(); remap_idx++) {
      auto& remap_val = remap_values[remap_idx];
      auto& remap_target = remap_types[remap_idx].first;
      RemapEntry::PerformRemap(remap_target, remap_val, source_map, target_map,
                               remap_map, from_type);
    }
  }
  if (!arguments[3]->IsFoldable()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_COLUMN_REFERENCE),
                    ERR_MSG("Default values must be constants"));
  }

  if (arguments[3]->GetReturnType().id() != LogicalTypeId::SQLNULL) {
    // (recursively) handle the defaults (if there are any)
    auto& default_types =
      StructType::GetChildTypes(arguments[3]->GetReturnType());
    for (idx_t default_idx = 0; default_idx < default_types.size();
         default_idx++) {
      auto& default_target = default_types[default_idx].first;
      auto& default_type = default_types[default_idx].second;
      RemapEntry::HandleDefault(default_idx, default_target.GetIdentifierName(),
                                default_type, target_map, remap_map);
    }
  }

  // construct the final remapping
  auto remap = RemapEntry::ConstructMap(to_type, remap_map);

  // push a cast for argument 0 to match up the source types to the target
  auto new_type = RemapEntry::RemapCast(from_type, remap_map);

  bound_function.GetArguments()[0] = std::move(new_type);
  bound_function.GetArguments()[1] = arguments[1]->GetReturnType();
  bound_function.GetArguments()[2] = arguments[2]->GetReturnType();
  bound_function.GetArguments()[3] = arguments[3]->GetReturnType();
  bound_function.SetReturnType(arguments[1]->GetReturnType());

  return std::make_unique<RemapStructBindData>(std::move(remap));
}

}  // namespace

ScalarFunction RemapStructFun::GetFunction() {
  ScalarFunction remap("remap_struct", {}, LogicalTypeId::ANY,
                       RemapStructFunction, RemapStructBind);
  remap.GetSignature()
    .AddParameter("input", LogicalTypeId::ANY)
    .AddParameter("target_type", LogicalTypeId::ANY)
    .AddParameter("mapping", LogicalTypeId::ANY)
    .AddParameter("defaults", LogicalTypeId::ANY);
  remap.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return remap;
}

}  // namespace duckdb
