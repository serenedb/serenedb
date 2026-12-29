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

#include <utility>

#include "iresearch/types/statistics/list.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/nested_functions.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {

static optional_idx TryGetVectorOffset(const list_entry_t& entry,
                                       const int64_t offset) {
  const auto place = static_cast<uint64_t>(offset);
  return place < entry.length ? optional_idx{entry.offset + place}
                              : optional_idx{};
}

static optional_idx TryGetChildOffset(const list_entry_t& list_entry,
                                      const int64_t offset) {
  // 1-based indexing
  if (offset == 0) {
    return optional_idx::Invalid();
  }

  const auto index_offset = (offset > 0) ? offset - 1 : offset;
  if (index_offset < 0) {
    const auto signed_list_length =
      UnsafeNumericCast<int64_t>(list_entry.length);
    if (signed_list_length + index_offset < 0) {
      return optional_idx::Invalid();
    }
    return optional_idx(
      list_entry.offset +
      UnsafeNumericCast<idx_t>(signed_list_length + index_offset));
  }

  const auto unsigned_offset = UnsafeNumericCast<idx_t>(index_offset);

  // Check that the offset is within the list
  if (unsigned_offset >= list_entry.length) {
    return optional_idx::Invalid();
  }

  return optional_idx(list_entry.offset + unsigned_offset);
}

static bool IsFirstOfSingleElementLists(const Vector& list,
                                        const Vector& offsets,
                                        const idx_t count,
                                        const int64_t first) {
  if (count == 0 || offsets.GetVectorType() != VectorType::CONSTANT_VECTOR ||
      ConstantVector::IsNull(offsets) ||
      ConstantVector::GetData<int64_t>(offsets)[0] != first ||
      list.GetVectorType() != VectorType::FLAT_VECTOR ||
      !FlatVector::Validity(list).CannotHaveNull() ||
      ListVector::GetListSize(list) != count ||
      ListVector::GetChild(list).GetVectorType() != VectorType::FLAT_VECTOR) {
    return false;
  }
  auto entries = FlatVector::GetData<list_entry_t>(list);
  bool single = true;
  for (idx_t i = 0; i < count; i++) {
    single &= entries[i].length == 1 && entries[i].offset == i;
  }
  return single;
}

template<bool FromZero>
static void ExecuteListExtract(Vector& result, const Vector& list,
                               const Vector& offsets) {
  D_ASSERT(list.GetType().id() == LogicalTypeId::LIST);
  const auto count = list.size();
  if (IsFirstOfSingleElementLists(list, offsets, count, FromZero ? 0 : 1)) {
    result.Reference(ListVector::GetChild(list));
    return;
  }

  auto list_entries = list.Values<list_entry_t>();
  auto offsets_entries = offsets.Values<int64_t>();
  auto& child_vector = ListVector::GetChild(list);

  SelectionVector sel(count);
  std::vector<idx_t> invalid_offsets;

  optional_idx first_valid_child_idx;
  for (idx_t i = 0; i < count; i++) {
    auto list_entry = list_entries[i];
    auto offsets_entry = offsets_entries[i];

    if (!list_entry.IsValid() || !offsets_entry.IsValid()) {
      invalid_offsets.push_back(i);
      continue;
    }

    const auto child_offset =
      FromZero
        ? TryGetVectorOffset(list_entry.GetValue(), offsets_entry.GetValue())
        : TryGetChildOffset(list_entry.GetValue(), offsets_entry.GetValue());

    if (!child_offset.IsValid()) {
      invalid_offsets.push_back(i);
      continue;
    }

    const auto child_idx = child_offset.GetIndex();
    sel.set_index(i, child_idx);

    if (!first_valid_child_idx.IsValid()) {
      // Save the first valid child as a dummy index to copy in
      // VectorOperations::Copy later
      first_valid_child_idx = child_idx;
    }
  }
  if (invalid_offsets.empty()) {
    // all entries found a match - we can just slice the child vector
    result.Slice(child_vector, sel, count);
    return;
  }

  if (first_valid_child_idx.IsValid()) {
    // Only copy if we found at least one valid child
    for (const auto& invalid_offset : invalid_offsets) {
      sel.set_index(invalid_offset, first_valid_child_idx.GetIndex());
    }
    VectorOperations::Copy(child_vector, result, sel, count, 0, 0);
  }

  // Copy:ing the vectors also copies the validity mask, so we set the rows with
  // invalid offsets (0) to false here.
  for (const auto& invalid_idx : invalid_offsets) {
    FlatVector::SetNull(result, invalid_idx, true);
  }
}

static void ExecuteStringExtract(Vector& result, const Vector& input_vector,
                                 const Vector& subscript_vector) {
  BinaryExecutor::Execute<string_t, int64_t, string_t>(
    input_vector, subscript_vector, result,
    [&](string_t input_string, int64_t subscript) {
      return SubstringUnicode(result, input_string, subscript, 1);
    });
  StringVector::AddHeapReference(result, input_vector);
}

static void ListExtractFunction(DataChunk& args, ExpressionState& state,
                                Vector& result) {
  D_ASSERT(args.ColumnCount() == 2);
  const auto count = args.size();

  const Vector& base = args.data[0];
  const Vector& subscript = args.data[1];

  switch (base.GetType().id()) {
    case LogicalTypeId::LIST:
      ExecuteListExtract<false>(result, base, subscript);
      break;
    case LogicalTypeId::VARCHAR:
      ExecuteStringExtract(result, base, subscript);
      break;
    case LogicalTypeId::SQLNULL:
      ConstantVector::SetNull(result, count_t(count));
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                      ERR_MSG("Specifier type not implemented"));
  }
}

static void VectorExtractFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  ExecuteListExtract<true>(result, args.data[0], args.data[1]);
}

static std::unique_ptr<FunctionData> ListExtractBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  auto& function = input.GetBoundFunction();
  D_ASSERT(function.GetArguments().size() == 2);
  if (const auto& type = arguments[0]->GetReturnType();
      irs::pg::IsCatalogVector(type)) {
    function.GetArguments()[0] = type;
    function.SetFunctionCallback(VectorExtractFunction);
    return nullptr;
  }
  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  return nullptr;
}

//! Extracting from a string throws if the index is outside of the range
//! supported by substring - if the index is a constant within that range the
//! extract cannot throw Extracting from a list returns NULL for indexes that
//! are out of range instead
static std::unique_ptr<FunctionData> StringExtractBind(
  BindScalarFunctionInput& input) {
  auto& bound_function = input.GetBoundFunction();
  auto index = input.TryGetConstant(1);
  if (!index) {
    bound_function.SetFallible();
    return nullptr;
  }
  std::string error;
  auto index_value = index->DefaultTryCastAs(LogicalType::BIGINT, &error);
  if (!index_value) {
    // the index is a constant that cannot be converted to an integer at all -
    // report that directly
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_TEXT_REPRESENTATION),
                    ERR_MSG(error));
  }
  if (index_value->IsNull() ||
      !SubstringInSupportedRange(BigIntValue::Get(*index_value), 1)) {
    bound_function.SetFallible();
  }
  return nullptr;
}

static std::unique_ptr<BaseStatistics> ListExtractStats(
  ClientContext& context, FunctionStatisticsInput& input) {
  auto& child_stats = input.child_stats;
  auto& list_child_stats = ListStats::GetChildStats(child_stats[0]);
  auto child_copy = list_child_stats.Copy();
  // list_extract always pushes a NULL, since if the offset is out of range for
  // a list it inserts a null
  child_copy.Set(StatsInfo::CAN_HAVE_NULL_VALUES);
  if (!child_stats[0].CanHaveNoNull() || !child_stats[1].CanHaveNoNull()) {
    child_copy.Set(StatsInfo::CANNOT_HAVE_VALID_VALUES);
  }
  return child_copy.ToUnique();
}

ScalarFunctionSet ListExtractFun::GetFunctions() {
  ScalarFunctionSet list_extract_set("list_extract");

  // the arguments and return types are actually set in the binder function
  ScalarFunction lfun(
    {LogicalType::LIST(LogicalType::TEMPLATE("T")), LogicalType::BIGINT},
    LogicalType::TEMPLATE("T"), ListExtractFunction, ListExtractBind,
    ListExtractStats);

  lfun.GetSignature().GetParameter(0).SetName("list");
  lfun.GetSignature().GetParameter(1).SetName("index");

  ScalarFunction sfun({LogicalType::VARCHAR, LogicalType::BIGINT},
                      LogicalType::VARCHAR, ListExtractFunction,
                      StringExtractBind);
  sfun.GetSignature().GetParameter(0).SetName("string");
  sfun.GetSignature().GetParameter(1).SetName("index");

  lfun.SetFallible();
  list_extract_set.AddFunction(lfun);
  list_extract_set.AddFunction(sfun);
  return list_extract_set;
}

ScalarFunctionSet ArrayExtractFun::GetFunctions() {
  ScalarFunctionSet array_extract_set("array_extract");

  // the arguments and return types are actually set in the binder function
  ScalarFunction lfun(
    {LogicalType::LIST(LogicalType::TEMPLATE("T")), LogicalType::BIGINT},
    LogicalType::TEMPLATE("T"), ListExtractFunction, ListExtractBind,
    ListExtractStats);

  lfun.GetSignature().GetParameter(0).SetName("list");
  lfun.GetSignature().GetParameter(1).SetName("index");

  ScalarFunction sfun({}, LogicalType::VARCHAR, ListExtractFunction,
                      StringExtractBind);
  sfun.GetSignature()
    .AddParameter("string", LogicalType::VARCHAR)
    .AddParameter("index", LogicalType::BIGINT);

  array_extract_set.AddFunction(lfun);
  array_extract_set.AddFunction(sfun);
  array_extract_set.AddFunction(GetKeyExtractFunction());
  array_extract_set.AddFunction(GetIndexExtractFunction());
  return array_extract_set;
}

}  // namespace duckdb
