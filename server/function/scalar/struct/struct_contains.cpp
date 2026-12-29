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
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/list/contains_or_position.hpp"
#include "server/function/scalar/struct/functions.hpp"

namespace duckdb {

template<typename T, typename RETURN_TYPE, bool FIND_NULLS>
static void TemplatedStructSearch(const Vector& input_vector,
                                  std::span<const Vector> members,
                                  const Vector& target, const idx_t count,
                                  Vector& result) {
  // If the return type is not a bool, return the position
  const auto return_pos = std::is_same<RETURN_TYPE, int32_t>::value;

  const auto& target_type = target.GetType();

  UnifiedVectorFormat vector_format;
  input_vector.ToUnifiedFormat(vector_format);

  UnifiedVectorFormat target_format;
  target.ToUnifiedFormat(target_format);
  const auto target_data = UnifiedVectorFormat::GetData<T>(target_format);

  std::vector<const T*> member_data_ptrs;
  std::vector<UnifiedVectorFormat> member_vectors;
  idx_t total_matches = 0;
  for (const auto& member : members) {
    if (member.GetType().InternalType() == target_type.InternalType()) {
      UnifiedVectorFormat member_format;
      member.ToUnifiedFormat(member_format);
      member_data_ptrs.push_back(
        UnifiedVectorFormat::GetData<T>(member_format));
      member_vectors.push_back(std::move(member_format));
      total_matches++;
    } else {
      member_data_ptrs.push_back(nullptr);
      member_vectors.push_back(UnifiedVectorFormat());
    }
  }

  if (total_matches == 0 && return_pos) {
    // if there are no members that match the target type, we cannot return a
    // position
    ConstantVector::SetNull(result, count_t(count));
    return;
  }

  auto result_data = FlatVector::Writer<RETURN_TYPE>(result, count);
  const auto member_count = members.size();
  for (idx_t row = 0; row < count; row++) {
    const auto& member_row_idx = vector_format.sel->get_index(row);

    if (!vector_format.validity.RowIsValid(member_row_idx)) {
      result_data.WriteNull();
      continue;
    }

    const auto& target_row_idx = target_format.sel->get_index(row);
    const bool target_valid = target_format.validity.RowIsValid(target_row_idx);

    // We are finished if we are not looking for NULL, and the target is NULL.
    const auto finished = !FIND_NULLS && !target_valid;
    // We did not find the target (finished, or struct is empty).
    if (finished) {
      if (!target_valid || return_pos) {
        result_data.WriteNull();
      } else {
        result_data.WriteValue(RETURN_TYPE(false));
      }
      continue;
    }

    bool found = false;
    RETURN_TYPE found_value{};

    for (idx_t member_idx = 0; member_idx < member_count; member_idx++) {
      auto& member_data_ptr = member_data_ptrs[member_idx];
      if (!member_data_ptr) {
        continue;  // skip if member data is not compatible with the target type
      }
      const auto& member_vector = member_vectors[member_idx];
      const auto member_data_idx = member_vector.sel->get_index(row);
      const auto col_valid = member_vector.validity.RowIsValid(member_data_idx);

      auto is_null = FIND_NULLS && !col_valid && !target_valid;
      auto both_valid_and_match =
        col_valid && target_valid &&
        Equals::Operation<T>(member_data_ptr[member_data_idx],
                             target_data[target_row_idx]);

      if (is_null || both_valid_and_match) {
        found = true;
        if (return_pos) {
          found_value = UnsafeNumericCast<int32_t>(member_idx + 1);
        } else {
          found_value = RETURN_TYPE(true);
        }
      }
    }

    if (!found) {
      if (return_pos) {
        result_data.WriteNull();
      } else {
        result_data.WriteValue(RETURN_TYPE(false));
      }
    } else {
      result_data.WriteValue(found_value);
    }
  }
}

template<typename RETURN_TYPE, bool FIND_NULLS>
static void StructNestedOp(const Vector& input_vector,
                           std::span<const Vector> members,
                           const Vector& target, const idx_t count,
                           Vector& result) {
  const OrderModifiers order_modifiers;

  // Set up sort keys for nested types.
  const auto members_size = members.size();
  std::vector<Vector> member_sort_key_vectors;
  for (idx_t i = 0; i < members_size; i++) {
    Vector member_sort_key_vec(LogicalType::BLOB, count);
    CreateSortKeyHelpers::CreateSortKeyWithValidity(
      members[i], member_sort_key_vec, order_modifiers, members[i].size());

    member_sort_key_vectors.push_back(std::move(member_sort_key_vec));
  }

  Vector target_sort_key_vec(LogicalType::BLOB, count);
  CreateSortKeyHelpers::CreateSortKeyWithValidity(
    target, target_sort_key_vec, order_modifiers, target.size());

  TemplatedStructSearch<string_t, RETURN_TYPE, FIND_NULLS>(
    input_vector, member_sort_key_vectors, target_sort_key_vec, count, result);
}

template<typename RETURN_TYPE, bool FIND_NULLS>
static void StructSearchOp(const Vector& input_vector,
                           std::span<const Vector> members,
                           const Vector& target, const idx_t count,
                           Vector& result) {
  const auto& target_type = target.GetType().InternalType();
  switch (target_type) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      return TemplatedStructSearch<int8_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::INT16:
      return TemplatedStructSearch<int16_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::INT32:
      return TemplatedStructSearch<int32_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::INT64:
      return TemplatedStructSearch<int64_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::INT128:
      return TemplatedStructSearch<hugeint_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::UINT8:
      return TemplatedStructSearch<uint8_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::UINT16:
      return TemplatedStructSearch<uint16_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::UINT32:
      return TemplatedStructSearch<uint32_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::UINT64:
      return TemplatedStructSearch<uint64_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::UINT128:
      return TemplatedStructSearch<uhugeint_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::FLOAT:
      return TemplatedStructSearch<float, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::DOUBLE:
      return TemplatedStructSearch<double, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::VARCHAR:
      return TemplatedStructSearch<string_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::INTERVAL:
      return TemplatedStructSearch<interval_t, RETURN_TYPE, FIND_NULLS>(
        input_vector, members, target, count, result);
    case PhysicalType::STRUCT:
    case PhysicalType::LIST:
    case PhysicalType::ARRAY:
      return StructNestedOp<RETURN_TYPE, FIND_NULLS>(input_vector, members,
                                                     target, count, result);
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("This function has not been implemented for logical type ",
                magic_enum::enum_name(target_type)));
  }
}

template<typename RETURN_TYPE, bool FIND_NULLS = false>
static void StructSearchFunction(DataChunk& args, ExpressionState& state,
                                 Vector& result) {
  if (result.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }

  const auto count = args.size();
  const auto& input_vector = args.data[0];
  const auto& members = StructVector::GetEntries(input_vector);
  const auto& target = args.data[1];

  StructSearchOp<RETURN_TYPE, FIND_NULLS>(input_vector, members, target, count,
                                          result);
}

static std::unique_ptr<FunctionData> StructContainsBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(bound_function.GetArguments().size() == 2);
  auto& child_type = arguments[0]->GetReturnType();
  if (child_type.id() == LogicalTypeId::UNKNOWN) {
    throw irs::ParameterNotResolved{};
  }

  if (child_type.id() == LogicalTypeId::SQLNULL) {
    bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
    bound_function.GetArguments()[1] = LogicalTypeId::UNKNOWN;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return nullptr;
  }

  auto& struct_children =
    StructType::GetChildTypes(arguments[0]->GetReturnType());
  if (struct_children.empty()) {
    // an empty struct contains nothing, the search always returns false (or
    // position 0)
    bound_function.GetArguments()[0] = child_type;
    return nullptr;
  }
  if (child_type.id() != LogicalTypeId::TUPLE) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_COLUMN),
      ERR_MSG(SQLQuotedIdentifier::ToString(bound_function.GetName()),
              " can only be used on unnamed structs"));
  }
  bound_function.GetArguments()[0] = child_type;

  // the value type must match one of the struct's children
  LogicalType max_child_type = arguments[1]->GetReturnType();
  std::vector<bool> compatible_children;
  for (auto& child : struct_children) {
    compatible_children.push_back(LogicalType::TryGetMaxLogicalType(
      context, child.second, max_child_type, max_child_type));
  }

  // cast all compatible children to the final max type
  child_list_t<LogicalType> cast_children;
  for (idx_t i = 0; i < struct_children.size(); i++) {
    auto& child = struct_children[i];
    cast_children.push_back(std::make_pair(
      child.first, compatible_children[i] ? max_child_type : child.second));
    if (compatible_children[i]) {
      bound_function.GetArguments()[1] = max_child_type;
    }
  }

  // the input is an unnamed struct - represent it as a TUPLE
  bound_function.GetArguments()[0] = LogicalType::TUPLE(cast_children);

  return nullptr;
}

ScalarFunction StructContainsFun::GetFunction() {
  ScalarFunction fun("struct_contains", {}, LogicalType::BOOLEAN,
                     StructSearchFunction<bool>, StructContainsBind);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::TUPLE)
    .AddParameter("entry", LogicalType::ANY);
  return fun;
}

ScalarFunction StructPositionFun::GetFunction() {
  ScalarFunction fun("struct_contains", {}, LogicalType::INTEGER,
                     StructSearchFunction<int32_t, true>, StructContainsBind);
  fun.GetSignature()
    .AddParameter("struct", LogicalTypeId::TUPLE)
    .AddParameter("entry", LogicalType::ANY);
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
