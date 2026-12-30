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

#include <absl/numeric/int128.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <memory>
#include <string_view>

#include "iresearch/types/decimal.hpp"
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
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression_binder.hpp"

namespace sdb::pg {
namespace {

int32_t BucketAfter(int32_t count) {
  int32_t bucket = 0;
  if (__builtin_add_overflow(count, 1, &bucket)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                    ERR_MSG("integer out of range"));
  }
  return bucket;
}

int32_t AscendingBucket(double operand, double low, double high,
                        int32_t count) {
  if (operand < low) {
    return 0;
  }
  if (operand >= high) {
    return BucketAfter(count);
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

void RequireBuckets(int32_t count) {
  if (count <= 0) {
    ThrowInvalidArgument("count must be greater than zero");
  }
}

int32_t WidthBucket(double operand, double low, double high, int32_t count) {
  RequireBuckets(count);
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

absl::uint128 Distance(int64_t from, int64_t to) {
  return static_cast<uint64_t>(to) - static_cast<uint64_t>(from);
}

absl::uint128 Distance(duckdb::hugeint_t from, duckdb::hugeint_t to) {
  return to.ToUint128() - from.ToUint128();
}

bool AddModulo(absl::uint128& sum, absl::uint128 value, absl::uint128 modulus) {
  const bool wraps = sum >= modulus - value;
  sum = wraps ? sum - (modulus - value) : sum + value;
  return wraps;
}

int32_t PartOf(absl::uint128 distance, absl::uint128 width, int32_t count) {
  uint64_t product = 0;
  if (absl::Uint128High64(width) == 0 &&
      !__builtin_mul_overflow(absl::Uint128Low64(distance),
                              static_cast<uint64_t>(count), &product)) {
    return static_cast<int32_t>(product / absl::Uint128Low64(width));
  }
  constexpr int kCountBits = std::numeric_limits<int32_t>::digits;
  if ((distance >> (128 - kCountBits)) == 0) {
    return static_cast<int32_t>(distance * count / width);
  }
  uint32_t part = 0;
  absl::uint128 rest = 0;
  for (auto bit = uint32_t{1} << (kCountBits - 1); bit != 0; bit >>= 1) {
    part = 2 * part + AddModulo(rest, rest, width);
    if ((static_cast<uint32_t>(count) & bit) != 0) {
      part += AddModulo(rest, distance, width);
    }
  }
  return static_cast<int32_t>(part);
}

template<typename T>
int32_t NumericWidthBucket(T operand, T low, T high, int32_t count) {
  RequireBuckets(count);
  if (low == high) {
    ThrowInvalidArgument("lower bound cannot equal upper bound");
  }
  const bool is_ascending = low < high;
  if (is_ascending ? operand < low : operand > low) {
    return 0;
  }
  if (is_ascending ? operand >= high : operand <= high) {
    return BucketAfter(count);
  }
  return 1 + (is_ascending
                ? PartOf(Distance(low, operand), Distance(low, high), count)
                : PartOf(Distance(operand, low), Distance(high, low), count));
}

template<auto Bucket>
void ReadBounds(duckdb::BoundScalarFunction& function,
                const duckdb::LogicalType& type) {
  for (duckdb::idx_t i = 0; i < 3; ++i) {
    function.GetArguments()[i] = type;
  }
  function.SetFunctionCallback(
    ScalarCall<decltype(Bucket)>::template Run<Bucket>);
}

std::unique_ptr<duckdb::FunctionData> BindNumericBounds(
  duckdb::BindScalarFunctionInput& input) {
  auto& function = input.GetBoundFunction();
  int32_t before_point = 0;
  int32_t scale = 0;
  for (duckdb::idx_t i = 0; i < 3; ++i) {
    const auto& type = input.GetArguments()[i]->GetReturnType();
    if (type.IsUnknown()) {
      throw duckdb::ParameterNotResolvedException{};
    }
    uint8_t width = 0;
    uint8_t digits = 0;
    if (!type.GetDecimalProperties(width, digits)) {
      ReadBounds<&WidthBucket>(function, duckdb::LogicalType::DOUBLE);
      return nullptr;
    }
    before_point = std::max(before_point, width - digits);
    scale = std::max<int32_t>(scale, digits);
  }
  const auto decimal = [&](uint8_t width) {
    return duckdb::LogicalType::DECIMAL(width, static_cast<uint8_t>(scale));
  };
  if (before_point + scale <= duckdb::Decimal::MAX_WIDTH_INT64) {
    ReadBounds<&NumericWidthBucket<int64_t>>(
      function, decimal(duckdb::Decimal::MAX_WIDTH_INT64));
  } else if (before_point + scale <= duckdb::Decimal::MAX_WIDTH_DECIMAL) {
    ReadBounds<&NumericWidthBucket<duckdb::hugeint_t>>(
      function, decimal(duckdb::Decimal::MAX_WIDTH_DECIMAL));
  } else {
    ReadBounds<&WidthBucket>(function, duckdb::LogicalType::DOUBLE);
  }
  return nullptr;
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
  auto& context = input.GetClientContext();
  const auto read = [&](duckdb::idx_t index, const duckdb::LogicalType& type) {
    auto& argument = input.GetArguments()[index];
    argument = duckdb::BoundCastExpression::AddCastToType(
      context, std::move(argument), type);
    duckdb::ExpressionBinder::PushCollation(
      context, argument, type, duckdb::CollationType::SORT_KEY_COLLATIONS);
    input.GetBoundFunction().GetArguments()[index] = argument->GetReturnType();
  };
  read(0, common);
  read(1, duckdb::LogicalType::LIST(common));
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
  const duckdb::LogicalType numeric{duckdb::LogicalTypeId::DECIMAL};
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
       .function =
         duckdb::ScalarFunction{
           {numeric, numeric, numeric, int4}, int4, nullptr, BindNumericBounds},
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
