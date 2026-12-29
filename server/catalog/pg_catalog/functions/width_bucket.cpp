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

#include <algorithm>
#include <cmath>
#include <memory>
#include <string_view>

#include "iresearch/types/operator/comparison.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/writer.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/system/function_registry.hpp"
#include "server/catalog/system/session.hpp"

namespace sdb::pg {
namespace {

int32_t AscendingBucket(double operand, double low, double high,
                        int32_t count) {
  if (operand < low) {
    return 0;
  }
  if (operand >= high) {
    int32_t bucket = 0;
    if (__builtin_add_overflow(count, 1, &bucket)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("integer out of range"));
    }
    return bucket;
  }
  const auto quotient = std::isinf(high - low)
                          ? (operand / 2 - low / 2) / (high / 2 - low / 2)
                          : (operand - low) / (high - low);
  return std::min(static_cast<int32_t>(count * quotient), count - 1) + 1;
}

[[noreturn]] void ThrowInvalidArgument(std::string_view message) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_ARGUMENT_FOR_WIDTH_BUCKET_FUNCTION),
                  ERR_MSG(message));
}

int32_t WidthBucket(double operand, double low, double high, int32_t count) {
  if (count <= 0) {
    ThrowInvalidArgument("count must be greater than zero");
  }
  if (std::isnan(operand) || std::isnan(low) || std::isnan(high)) {
    ThrowInvalidArgument("operand, lower bound, and upper bound cannot be NaN");
  }
  if (std::isinf(low) || std::isinf(high)) {
    ThrowInvalidArgument("lower and upper bounds must be finite");
  }
  if (low == high) {
    ThrowInvalidArgument("lower bound cannot equal upper bound");
  }
  return low < high ? AscendingBucket(operand, low, high, count)
                    : AscendingBucket(-operand, -low, -high, count);
}

std::unique_ptr<duckdb::FunctionData> BindThresholds(
  duckdb::BindScalarFunctionInput& input) {
  const auto& operand = input.GetArguments()[0]->GetReturnType();
  const auto thresholds =
    duckdb::ArrayType::ConvertToList(input.GetArguments()[1]->GetReturnType());
  if (thresholds.IsUnknown()) {
    throw irs::ParameterNotResolved{};
  }
  if (thresholds.id() != duckdb::LogicalTypeId::LIST) {
    return nullptr;
  }
  const auto& element = duckdb::ListType::GetChildType(thresholds);
  if (element.id() == duckdb::LogicalTypeId::LIST) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
                    ERR_MSG("thresholds must be one-dimensional array"));
  }
  duckdb::LogicalType common;
  if (!duckdb::LogicalType::TryGetMaxLogicalType(input.GetClientContext(),
                                                 operand, element, common)) {
    const auto session = MakeSession(&input.GetClientContext());
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
      ERR_MSG("function width_bucket(",
              pg::AsView(FormatTypeOut(session, operand)), ", ",
              pg::AsView(FormatTypeOut(session, thresholds)),
              ") does not exist"),
      ERR_HINT("No function matches the given name and argument types. You "
               "might need to add explicit type casts."));
  }
  auto& function = input.GetBoundFunction();
  function.GetArguments()[0] = common;
  function.GetArguments()[1] = duckdb::LogicalType::LIST(common);
  return nullptr;
}

void ThresholdsFunction(duckdb::DataChunk& args, duckdb::ExpressionState&,
                        duckdb::Vector& result) {
  const auto count = args.size();
  const auto& lists = args.data[1];
  const auto threshold_count = duckdb::ListVector::GetListSize(lists);
  const duckdb::OrderModifiers modifiers{duckdb::OrderType::ASCENDING,
                                         duckdb::OrderByNullType::NULLS_LAST};
  duckdb::Vector operand_keys{duckdb::LogicalType::BLOB, count};
  duckdb::Vector threshold_keys{duckdb::LogicalType::BLOB, threshold_count};
  duckdb::CreateSortKeyHelpers::CreateSortKeyWithValidity(
    args.data[0], operand_keys, modifiers, count);
  duckdb::CreateSortKeyHelpers::CreateSortKeyWithValidity(
    duckdb::ListVector::GetChild(lists), threshold_keys, modifiers,
    threshold_count);
  duckdb::UnifiedVectorFormat list_format;
  lists.ToUnifiedFormat(list_format);
  const auto* entries =
    duckdb::UnifiedVectorFormat::GetData<duckdb::list_entry_t>(list_format);
  const auto operands = operand_keys.Values<duckdb::string_t>();
  const auto* thresholds =
    duckdb::FlatVector::GetData<duckdb::string_t>(threshold_keys);
  const auto& threshold_validity = duckdb::FlatVector::Validity(threshold_keys);
  auto writer = duckdb::FlatVector::Writer<int32_t>(result, count);
  for (duckdb::idx_t row = 0; row < count; ++row) {
    const auto list = list_format.sel->get_index(row);
    const auto operand = operands[row];
    if (!list_format.validity.RowIsValid(list) || !operand.IsValid()) {
      writer.WriteNull();
      continue;
    }
    const auto& entry = entries[list];
    if (!threshold_validity.CheckAllValid(entry.offset + entry.length,
                                          entry.offset)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("thresholds array must not contain NULLs"));
    }
    const auto* first = thresholds + entry.offset;
    const auto* bucket = std::upper_bound(
      first, first + entry.length, operand.GetValue(),
      [](const duckdb::string_t& left, const duckdb::string_t& right) {
        return duckdb::LessThan::Operation(left, right);
      });
    writer.WriteValue(static_cast<int32_t>(bucket - first));
  }
}

}  // namespace

void RegisterWidthBucketFunctions(duckdb::BuiltinFunctions& loader) {
  using enum duckdb::FunctionStability;
  const auto float8 = duckdb::LogicalType::DOUBLE;
  const auto int4 = duckdb::LogicalType::INTEGER;
  const duckdb::LogicalType any{duckdb::LogicalType::ANY};
  RegisterScalars(
    loader,
    {
      {.name = "width_bucket",
       .function = Scalar<&WidthBucket>({float8, float8, float8, int4}, int4),
       .stability = CONSISTENT,
       .fallible = true},
      {.name = "width_bucket",
       .function = duckdb::ScalarFunction{{any, duckdb::LogicalType::LIST(any)},
                                          int4,
                                          ThresholdsFunction,
                                          BindThresholds},
       .stability = CONSISTENT,
       .fallible = true},
    });
}

}  // namespace sdb::pg
