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

#include "iresearch/types/cast/fidelity.hpp"

#include <algorithm>
#include <limits>
#include <optional>

#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/debug/d_assert.hpp"

namespace duckdb {
namespace {

bool HoldsEveryInteger(const LogicalType& source_type,
                       const LogicalType& target_type) {
  const auto source_size = GetTypeIdSize(source_type.InternalType());
  const auto target_size = GetTypeIdSize(target_type.InternalType());
  if (source_type.IsSigned() == target_type.IsSigned()) {
    return source_size <= target_size;
  }
  return target_type.IsSigned() && source_size < target_size;
}

bool HoldsEveryDecimal(const LogicalType& source_type,
                       const LogicalType& target_type) {
  if (target_type.IsUnsigned()) {
    return false;
  }
  uint8_t source_width, source_scale, target_width, target_scale;
  source_type.GetDecimalProperties(source_width, source_scale);
  target_type.GetDecimalProperties(target_width, target_scale);
  const bool is_huge = source_type.id() == LogicalTypeId::HUGEINT ||
                       source_type.id() == LogicalTypeId::UHUGEINT;
  const auto source_digits = source_width - source_scale + int(is_huge);
  const auto target_digits =
    target_width - target_scale - int(target_type.IsIntegral());
  return source_digits <= target_digits;
}

CastFidelity ExactNumericCastFidelity(const LogicalType& source_type,
                                      const LogicalType& target_type) {
  if (target_type.IsFloating()) {
    const auto mantissa = target_type.id() == LogicalTypeId::DOUBLE
                            ? std::numeric_limits<double>::digits
                            : std::numeric_limits<float>::digits;
    const bool is_exact =
      source_type.IsIntegral() &&
      GetTypeIdSize(source_type.InternalType()) * 8 <= idx_t(mantissa);
    return is_exact ? CastFidelity::Value : CastFidelity::Order;
  }
  if (target_type.id() == LogicalTypeId::BIGNUM) {
    return source_type.IsIntegral() ? CastFidelity::Value
                                    : CastFidelity::Nothing;
  }
  if (target_type.id() == LogicalTypeId::UUID) {
    return source_type.id() == LogicalTypeId::UHUGEINT ? CastFidelity::Value
                                                       : CastFidelity::Nothing;
  }
  if (!target_type.IsNumeric()) {
    return CastFidelity::Nothing;
  }
  if (source_type.IsIntegral() && target_type.IsIntegral()) {
    return HoldsEveryInteger(source_type, target_type)
             ? CastFidelity::Value
             : CastFidelity::ValueOrError;
  }
  uint8_t width, source_scale, target_scale;
  source_type.GetDecimalProperties(width, source_scale);
  target_type.GetDecimalProperties(width, target_scale);
  if (target_scale < source_scale) {
    return CastFidelity::Order;
  }
  return HoldsEveryDecimal(source_type, target_type)
           ? CastFidelity::Value
           : CastFidelity::ValueOrError;
}

struct TimestampPrecision {
  uint8_t digits;
  bool has_zone;
};

std::optional<TimestampPrecision> GetTimestampPrecision(LogicalTypeId type) {
  switch (type) {
    case LogicalTypeId::TIMESTAMP_SEC:
      return TimestampPrecision{.digits = 0, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_MS:
      return TimestampPrecision{.digits = 3, .has_zone = false};
    case LogicalTypeId::TIMESTAMP:
      return TimestampPrecision{.digits = 6, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_NS:
      return TimestampPrecision{.digits = 9, .has_zone = false};
    case LogicalTypeId::TIMESTAMP_TZ:
      return TimestampPrecision{.digits = 6, .has_zone = true};
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TimestampPrecision{.digits = 9, .has_zone = true};
    default:
      return std::nullopt;
  }
}

CastFidelity TimestampCastFidelity(LogicalTypeId source, LogicalTypeId target) {
  const auto from = *GetTimestampPrecision(source);
  if (target == LogicalTypeId::VARCHAR) {
    return CastFidelity::Distinctness;
  }
  if (target == LogicalTypeId::DATE) {
    return from.has_zone ? CastFidelity::Nothing : CastFidelity::Order;
  }
  const auto to = GetTimestampPrecision(target);
  if (!to || to->has_zone != from.has_zone) {
    return CastFidelity::Nothing;
  }
  return to->digits >= from.digits ? CastFidelity::Value : CastFidelity::Order;
}

CastFidelity ElementCastFidelity(const LogicalType& source_type,
                                 const LogicalType& target_type) {
  const auto kept = GetCastFidelity(source_type, target_type);
  return kept == CastFidelity::Order ? CastFidelity::Nothing : kept;
}

CastFidelity NestedCastFidelity(const LogicalType& source_type,
                                const LogicalType& target_type) {
  if (source_type.id() != target_type.id()) {
    return CastFidelity::Nothing;
  }
  switch (source_type.id()) {
    case LogicalTypeId::LIST:
      return ElementCastFidelity(ListType::GetChildType(source_type),
                                 ListType::GetChildType(target_type));
    case LogicalTypeId::ARRAY:
      if (ArrayType::IsAnySize(source_type) ||
          ArrayType::IsAnySize(target_type) ||
          ArrayType::GetSize(source_type) != ArrayType::GetSize(target_type)) {
        return CastFidelity::Nothing;
      }
      return ElementCastFidelity(ArrayType::GetChildType(source_type),
                                 ArrayType::GetChildType(target_type));
    case LogicalTypeId::MAP:
      return std::min(ElementCastFidelity(MapType::KeyType(source_type),
                                          MapType::KeyType(target_type)),
                      ElementCastFidelity(MapType::ValueType(source_type),
                                          MapType::ValueType(target_type)));
    default: {
      auto& source_children = StructType::GetChildTypes(source_type);
      auto& target_children = StructType::GetChildTypes(target_type);
      if (source_type.Oid() != target_type.Oid() ||
          source_children.size() != target_children.size()) {
        return CastFidelity::Nothing;
      }
      auto kept = CastFidelity::Value;
      for (idx_t i = 0; i < source_children.size(); i++) {
        if (source_children[i].first != target_children[i].first) {
          return CastFidelity::Nothing;
        }
        kept = std::min(kept, ElementCastFidelity(source_children[i].second,
                                                  target_children[i].second));
      }
      return kept;
    }
  }
}

}  // namespace

CastFidelity GetCastFidelity(const LogicalType& source_type,
                             const LogicalType& target_type) {
  D_ASSERT(source_type.IsValid() && target_type.IsValid());
  if (source_type.IsDomain() || target_type.IsDomain()) {
    return CastFidelity::Nothing;
  }
  if (source_type == target_type) {
    return CastFidelity::Value;
  }
  if (source_type.HasBase() || target_type.HasBase()) {
    return GetCastFidelity(source_type.Base(), target_type.Base());
  }
  if ((source_type.IsNamed() || target_type.IsNamed()) &&
      CastFunctionSet::Get().HasRegisteredConversion(source_type,
                                                     target_type)) {
    return CastFidelity::Nothing;
  }
  const auto target = target_type.id();
  switch (source_type.id()) {
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::UHUGEINT:
    case LogicalTypeId::DECIMAL:
      return ExactNumericCastFidelity(source_type, target_type);
    case LogicalTypeId::FLOAT:
      if (target == LogicalTypeId::DOUBLE) {
        return CastFidelity::Value;
      }
      [[fallthrough]];
    case LogicalTypeId::DOUBLE:
      return target_type.IsNumeric() ? CastFidelity::Order
                                     : CastFidelity::Nothing;
    case LogicalTypeId::BIGNUM:
      return target_type.IsIntegral() ? CastFidelity::Value
                                      : CastFidelity::Nothing;
    case LogicalTypeId::DATE: {
      const auto to = GetTimestampPrecision(target);
      if (to && !to->has_zone) {
        return CastFidelity::Value;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    }
    case LogicalTypeId::TIME:
      if (target == LogicalTypeId::TIME_NS ||
          target == LogicalTypeId::INTERVAL) {
        return CastFidelity::Value;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    case LogicalTypeId::TIME_NS:
      if (target == LogicalTypeId::TIME) {
        return CastFidelity::Order;
      }
      return target == LogicalTypeId::VARCHAR ? CastFidelity::Distinctness
                                              : CastFidelity::Nothing;
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return TimestampCastFidelity(source_type.id(), target);
    case LogicalTypeId::UUID:
      return target == LogicalTypeId::UHUGEINT || target == LogicalTypeId::BLOB
               ? CastFidelity::Value
               : CastFidelity::Nothing;
    case LogicalTypeId::BLOB:
      return target == LogicalTypeId::UUID ? CastFidelity::Value
                                           : CastFidelity::Nothing;
    case LogicalTypeId::GEOMETRY:
    case LogicalTypeId::GEOGRAPHY: {
      if (target != LogicalTypeId::GEOMETRY && target != source_type.id()) {
        return CastFidelity::Nothing;
      }
      const auto shape = GeoType::GetShape(target_type);
      return shape && GeoType::GetShape(source_type) != shape
               ? CastFidelity::ValueOrError
               : CastFidelity::Value;
    }
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY:
    case LogicalTypeId::MAP:
    case LogicalTypeId::STRUCT:
    case LogicalTypeId::TUPLE:
      return NestedCastFidelity(source_type, target_type);
    case LogicalTypeId::ENUM:
      return target == LogicalTypeId::ENUM ? CastFidelity::UnorderedValue
                                           : CastFidelity::Nothing;
    case LogicalTypeId::INVALID:
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::UNKNOWN:
    case LogicalTypeId::ANY:
    case LogicalTypeId::UNBOUND:
    case LogicalTypeId::TEMPLATE:
    case LogicalTypeId::TYPE:
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::CHAR:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BIT:
    case LogicalTypeId::STRING_LITERAL:
    case LogicalTypeId::INTEGER_LITERAL:
    case LogicalTypeId::INTERVAL:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::UNION:
    case LogicalTypeId::VARIANT:
    case LogicalTypeId::POINTER:
    case LogicalTypeId::VALIDITY:
    case LogicalTypeId::TABLE:
    case LogicalTypeId::LAMBDA:
      return CastFidelity::Nothing;
  }
  return CastFidelity::Nothing;
}

bool CastKeepsOrder(const LogicalType& source_type,
                    const LogicalType& target_type) {
  const auto kept = GetCastFidelity(source_type.Base(), target_type.Base());
  return kept == CastFidelity::Order || kept == CastFidelity::ValueOrError ||
         kept == CastFidelity::Value;
}

}  // namespace duckdb
