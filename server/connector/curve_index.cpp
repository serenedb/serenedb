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

#include "connector/curve_index.hpp"

#include <absl/base/internal/endian.h>
#include <absl/strings/ascii.h>

#include <iresearch/common/vector/constant_vector.hpp>
#include <iresearch/common/vector/flat_vector.hpp>
#include <iresearch/common/vector/string_vector.hpp>
#include <iresearch/common/vector/struct_vector.hpp>
#include <iresearch/common/vector/unified_vector_format.hpp>
#include <iresearch/execution/expression_executor.hpp>
#include <iresearch/pg/types/logical.hpp>
#include <iresearch/planner/expression/bound_constant_expression.hpp>
#include <iresearch/planner/expression/bound_function_expression.hpp>
#include <iresearch/utils/assert.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception_macro.hpp>

#include "connector/geo_validate.hpp"
#include "connector/inet_terms.hpp"

namespace sdb::connector {
namespace {

inline constexpr std::string_view kMortonCurve = "morton";
inline constexpr std::string_view kHilbertCurve = "hilbert";
inline constexpr std::string_view kRowFunction = "row";
inline constexpr std::string_view kStructPackFunction = "struct_pack";

inline constexpr std::string_view kCoordinateTypes =
  "an integer, FLOAT, DOUBLE, DATE, TIMESTAMP, TIMESTAMPTZ or INET";

std::optional<CurveFamily> CoordinateFamily(const duckdb::LogicalType& type) {
  using enum duckdb::LogicalTypeId;
  if (irs::pg::IsInet(type)) {
    return CurveFamily::Inet;
  }
  switch (type.id()) {
    case SQLNULL:
      return CurveFamily::Null;
    case TINYINT:
    case SMALLINT:
    case INTEGER:
    case BIGINT:
      return CurveFamily::Signed;
    case UTINYINT:
    case USMALLINT:
    case UINTEGER:
    case UBIGINT:
      return CurveFamily::Unsigned;
    case FLOAT:
    case DOUBLE:
      return CurveFamily::Float;
    case DATE:
      return CurveFamily::Date;
    case TIMESTAMP:
      return CurveFamily::Timestamp;
    case TIMESTAMP_TZ:
      return CurveFamily::TimestampTz;
    default:
      return std::nullopt;
  }
}

uint64_t SignedKey(int64_t value, uint32_t width) noexcept {
  return (static_cast<uint64_t>(value) << (64 - width)) ^ sdb::curve::kSignBit;
}

uint64_t UnsignedKey(uint64_t value, uint32_t width) noexcept {
  return value << (64 - width);
}

uint32_t KeyWidth(const CurveAxis& axis) {
  switch (axis.family) {
    case CurveFamily::Signed:
    case CurveFamily::Unsigned:
    case CurveFamily::Date:
      return static_cast<uint32_t>(
        duckdb::GetTypeIdSize(axis.type.InternalType()) * 8);
    default:
      return 64;
  }
}

bool Normalized(const CurveAxis& axis) noexcept {
  return !std::holds_alternative<std::monostate>(axis.range);
}

uint32_t KeyShift(const CurveAxis& axis) {
  if (axis.family == CurveFamily::Inet) {
    const auto* keys = std::get_if<CurveKeyRange>(&axis.range);
    return keys && keys->hi < sdb::curve::kSignBit ? 31 : 0;
  }
  return 64 - KeyWidth(axis);
}

uint32_t AxisBits(const CurveAxis& axis) {
  if (axis.family == CurveFamily::Null) {
    return 0;
  }
  if (const auto* keys = std::get_if<CurveKeyRange>(&axis.range)) {
    return std::bit_width(keys->hi - keys->lo) - KeyShift(axis);
  }
  if (const auto* ipv6 = std::get_if<CurveIpv6Range>(&axis.range)) {
    const auto span = ipv6->hi - ipv6->lo;
    return absl::Uint128High64(span) == 0
             ? std::bit_width(absl::Uint128Low64(span))
             : 64;
  }
  if (std::holds_alternative<CurveDoubleRange>(axis.range)) {
    return 64;
  }
  return 64 - KeyShift(axis);
}

struct InetValue {
  inet_terms::Family family = inet_terms::Family::V4;
  absl::uint128 network = 0;
};

InetValue InetNetwork(inet_terms::Family family, absl::uint128 address,
                      uint16_t mask) noexcept {
  const auto bits = inet_terms::MaxBits(family);
  if (mask >= bits) {
    return {.family = family, .network = address};
  }
  const auto host = absl::Uint128Max() >> (128 - bits + mask);
  return {.family = family, .network = address & ~host};
}

InetValue StoredInet(uint8_t ip_type, duckdb::hugeint_t address,
                     uint16_t mask) noexcept {
  const auto family = static_cast<inet_terms::Family>(ip_type);
  if (family == inet_terms::Family::V6) {
    return InetNetwork(family,
                       absl::MakeUint128(static_cast<uint64_t>(address.upper) ^
                                           irs::pg::kInetV6SortBit,
                                         address.lower),
                       mask);
  }
  return InetNetwork(family, address.lower, mask);
}

uint64_t InetKey(const InetValue& value) noexcept {
  if (value.family == inet_terms::Family::V6) {
    return sdb::curve::kSignBit | (absl::Uint128High64(value.network) >> 1);
  }
  return absl::Uint128Low64(value.network) << 31;
}

std::optional<InetValue> DecodeInet(const duckdb::Value& value) {
  const auto inet = inet_terms::FromValue(value);
  if (!inet) {
    return std::nullopt;
  }
  const auto* address = inet->address.data();
  if (inet->family == inet_terms::Family::V6) {
    return InetNetwork(
      inet->family,
      absl::MakeUint128(absl::big_endian::Load64(address),
                        absl::big_endian::Load64(address + sizeof(uint64_t))),
      inet->mask);
  }
  return InetNetwork(inet->family, absl::big_endian::Load32(address),
                     inet->mask);
}

std::optional<InetValue> ToInet(const duckdb::Value& bound) {
  if (!irs::pg::IsInet(bound.type())) {
    return std::nullopt;
  }
  return DecodeInet(bound);
}

uint64_t Ipv6RangeKey(const CurveIpv6Range& range, InetValue value) noexcept {
  if (value.family != inet_terms::Family::V6) {
    return 0;
  }
  const auto offset = std::clamp(value.network, range.lo, range.hi) - range.lo;
  const auto span = range.hi - range.lo;
  const auto high = absl::Uint128High64(span);
  if (high == 0) {
    return absl::Uint128Low64(offset)
           << std::countl_zero(absl::Uint128Low64(span));
  }
  return absl::Uint128Low64(offset >> (64 - std::countl_zero(high)));
}

struct RawBound {
  uint64_t key = 0;
  double value = 0;
  bool exact = false;
};

std::optional<RawBound> ToRaw(const CurveAxis& axis,
                              const duckdb::Value& bound) {
  using enum duckdb::LogicalTypeId;
  const auto type = bound.type().id();
  const bool is_signed = bound.type().IsSigned() && type != HUGEINT;
  const bool is_unsigned = bound.type().IsUnsigned() && type != UHUGEINT;
  const auto width = KeyWidth(axis);
  switch (axis.family) {
    case CurveFamily::Signed: {
      const auto max = std::numeric_limits<int64_t>::max() >> (64 - width);
      if (is_signed) {
        const auto value = bound.GetValue<int64_t>();
        const auto clamped = std::clamp(value, -max - 1, max);
        return RawBound{
          .key = SignedKey(clamped, width),
          .exact = clamped == value,
        };
      }
      if (is_unsigned) {
        const auto value = bound.GetValue<uint64_t>();
        const auto limit = static_cast<uint64_t>(max);
        return RawBound{
          .key = SignedKey(static_cast<int64_t>(std::min(value, limit)), width),
          .exact = value <= limit,
        };
      }
      return std::nullopt;
    }
    case CurveFamily::Unsigned: {
      const auto max = std::numeric_limits<uint64_t>::max() >> (64 - width);
      if (is_unsigned) {
        const auto value = bound.GetValue<uint64_t>();
        return RawBound{
          .key = UnsignedKey(std::min(value, max), width),
          .exact = value <= max,
        };
      }
      if (is_signed) {
        const auto value = bound.GetValue<int64_t>();
        const auto clamped =
          value < 0 ? 0 : std::min(static_cast<uint64_t>(value), max);
        return RawBound{
          .key = UnsignedKey(clamped, width),
          .exact = static_cast<uint64_t>(value) == clamped,
        };
      }
      return std::nullopt;
    }
    case CurveFamily::Float:
      if (type == FLOAT || type == DOUBLE) {
        return RawBound{.value = bound.GetValue<double>(), .exact = true};
      }
      if (is_signed) {
        const auto value = bound.GetValue<int64_t>();
        const auto converted = static_cast<double>(value);
        return RawBound{
          .value = converted,
          .exact =
            converted < 0x1p63 && static_cast<int64_t>(converted) == value,
        };
      }
      if (is_unsigned) {
        const auto value = bound.GetValue<uint64_t>();
        const auto converted = static_cast<double>(value);
        return RawBound{
          .value = converted,
          .exact =
            converted < 0x1p64 && static_cast<uint64_t>(converted) == value,
        };
      }
      if (type == DECIMAL) {
        return RawBound{
          .value =
            bound.DefaultCastAs(duckdb::LogicalType::DOUBLE).GetValue<double>(),
        };
      }
      return std::nullopt;
    case CurveFamily::Date:
      if (type != DATE) {
        return std::nullopt;
      }
      return RawBound{
        .key = SignedKey(bound.GetValue<duckdb::date_t>().days, width),
        .exact = true,
      };
    case CurveFamily::Timestamp:
      if (type != TIMESTAMP) {
        return std::nullopt;
      }
      return RawBound{
        .key = SignedKey(bound.GetValue<duckdb::timestamp_t>().value, width),
        .exact = true,
      };
    case CurveFamily::TimestampTz:
      if (type != TIMESTAMP_TZ) {
        return std::nullopt;
      }
      return RawBound{
        .key = SignedKey(bound.GetValue<duckdb::timestamp_tz_t>().value, width),
        .exact = true,
      };
    case CurveFamily::Inet: {
      const auto inet = ToInet(bound);
      if (!inet) {
        return std::nullopt;
      }
      return RawBound{.key = InetKey(*inet)};
    }
    case CurveFamily::Null:
      break;
  }
  return std::nullopt;
}

uint64_t MapKey(const CurveAxis& axis, uint64_t key) noexcept {
  const auto* keys = std::get_if<CurveKeyRange>(&axis.range);
  return keys ? sdb::curve::NormalizeKey(key, keys->lo, keys->hi) : key;
}

uint64_t MapDouble(const CurveAxis& axis, double value) noexcept {
  const auto* values = std::get_if<CurveDoubleRange>(&axis.range);
  return values ? sdb::curve::NormalizeDouble(value, values->lo, values->hi)
                : sdb::curve::EncodeDouble(value);
}

uint64_t InetAxisKey(const CurveAxis& axis, InetValue value) noexcept {
  if (const auto* ipv6 = std::get_if<CurveIpv6Range>(&axis.range)) {
    return Ipv6RangeKey(*ipv6, value);
  }
  return MapKey(axis, InetKey(value));
}

template<typename T>
T Load(const duckdb::UnifiedVectorFormat& format, duckdb::idx_t index) {
  return duckdb::UnifiedVectorFormat::GetDataUnsafe<T>(format)[index];
}

uint64_t AxisKey(const CurveAxis& axis,
                 const duckdb::RecursiveUnifiedVectorFormat& format,
                 duckdb::idx_t row) {
  using enum duckdb::LogicalTypeId;
  const auto& unified = format.unified;
  const auto index = unified.sel->get_index(row);
  const auto signed_key = [&](int64_t value, uint32_t width) {
    return MapKey(axis, SignedKey(value, width));
  };
  const auto unsigned_key = [&](uint64_t value, uint32_t width) {
    return MapKey(axis, UnsignedKey(value, width));
  };
  if (axis.family == CurveFamily::Inet) {
    const auto& type = format.children[irs::pg::kInetIpTypeChild].unified;
    const auto& address = format.children[irs::pg::kInetAddressChild].unified;
    const auto& mask = format.children[irs::pg::kInetMaskChild].unified;
    return InetAxisKey(
      axis,
      StoredInet(Load<uint8_t>(type, type.sel->get_index(row)),
                 Load<duckdb::hugeint_t>(address, address.sel->get_index(row)),
                 Load<uint16_t>(mask, mask.sel->get_index(row))));
  }
  switch (axis.type.id()) {
    case TINYINT:
      return signed_key(Load<int8_t>(unified, index), 8);
    case SMALLINT:
      return signed_key(Load<int16_t>(unified, index), 16);
    case INTEGER:
    case DATE:
      return signed_key(Load<int32_t>(unified, index), 32);
    case BIGINT:
    case TIMESTAMP:
    case TIMESTAMP_TZ:
      return signed_key(Load<int64_t>(unified, index), 64);
    case UTINYINT:
      return unsigned_key(Load<uint8_t>(unified, index), 8);
    case USMALLINT:
      return unsigned_key(Load<uint16_t>(unified, index), 16);
    case UINTEGER:
      return unsigned_key(Load<uint32_t>(unified, index), 32);
    case UBIGINT:
      return unsigned_key(Load<uint64_t>(unified, index), 64);
    case FLOAT:
      return MapDouble(axis, Load<float>(unified, index));
    case DOUBLE:
      return MapDouble(axis, Load<double>(unified, index));
    default:
      SDB_UNREACHABLE();
  }
}

void ReplaceOption(std::unique_ptr<duckdb::Expression>& argument,
                   duckdb::Value value) {
  auto alias = argument->GetAlias();
  argument =
    std::make_unique<duckdb::BoundConstantExpression>(std::move(value));
  argument->SetAlias(std::move(alias));
}

struct CurveArguments {
  duckdb::ClientContext& context;
  const duckdb::FunctionSignature& signature;
  std::vector<std::unique_ptr<duckdb::Expression>>& args;
  std::string_view function;

  std::unique_ptr<duckdb::Expression>& Argument(std::string_view name) const {
    const auto index =
      signature.GetParameterIndexByName(duckdb::Identifier{name});
    SDB_ASSERT(index.IsValid() && index.GetIndex() < args.size());
    return args[index.GetIndex()];
  }

  duckdb::Value Option(std::string_view name) const {
    auto& argument = Argument(name);
    if (!argument->IsFoldable()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(function, "(): option \"", name, "\" must be a constant"));
    }
    auto value = duckdb::ExpressionExecutor::EvaluateScalar(context, *argument);
    ReplaceOption(argument, value);
    return value;
  }

  uint32_t Limit(std::string_view name, uint32_t min, uint32_t max,
                 uint32_t fallback) const {
    const auto value = Option(name);
    if (value.IsNull()) {
      return fallback;
    }
    const auto n = value.GetValue<int64_t>();
    if (n >= min && n <= max) {
      return static_cast<uint32_t>(n);
    }
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(function, "(): option \"", name, "\" must be between ", min,
              " and ", max, ", got ", value.ToString()));
  }

  bool Hilbert() const {
    const auto kind = Option("kind");
    const auto curve =
      kind.IsNull() ? std::string{kMortonCurve}
                    : absl::AsciiStrToLower(duckdb::StringValue::Get(kind));
    if (curve != kMortonCurve && curve != kHilbertCurve) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG(function, "(): option \"kind\" must be '", kMortonCurve,
                "' or '", kHilbertCurve, "', got '", curve, "'"));
    }
    ReplaceOption(Argument("kind"), duckdb::Value{curve});
    return curve == kHilbertCurve;
  }
};

const duckdb::Value* BoundComponent(const duckdb::Value& bounds,
                                    std::string_view name, uint32_t axis,
                                    uint32_t dimensions) {
  if (bounds.IsNull()) {
    return nullptr;
  }
  if (irs::pg::IsInet(bounds.type()) ||
      duckdb::StructType::GetChildCount(bounds.type()) != dimensions) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("sdb_curve(): option \"", name, "\" must be a ROW of ",
              dimensions, " values, got ", bounds.type().ToString()));
  }
  const auto& component = duckdb::StructValue::GetChildren(bounds)[axis];
  return component.IsNull() ? nullptr : &component;
}

[[noreturn]] void ThrowBoundMismatch(std::string_view what,
                                     const duckdb::Value& bound, uint32_t axis,
                                     const CurveAxis& target) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
    ERR_MSG("sdb_curve(): ", what, " ", bound.type().ToString(),
            " does not match coordinate ", axis + 1, " of type ",
            target.type.ToString(), "; cast the bound explicitly"));
}

[[noreturn]] void ThrowBadBounds(duckdb::ClientContext& context, uint32_t index,
                                 std::string_view need,
                                 const duckdb::Value& lower,
                                 const duckdb::Value& upper) {
  const auto text = [&](const duckdb::Value& value) {
    return value.CastAs(context, duckdb::LogicalType::VARCHAR).ToString();
  };
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                  ERR_MSG("sdb_curve(): coordinate ", index + 1, " needs ",
                          need, ", got ", text(lower), " and ", text(upper)));
}

inline constexpr std::string_view kInetBoundsNeed =
  "INET bounds with lower < upper on the curve, which places a value at its "
  "network";

void Normalize(duckdb::ClientContext& context, CurveAxis& axis, uint32_t index,
               const duckdb::Value* lower, const duckdb::Value* upper) {
  if (!lower && !upper) {
    return;
  }
  if (!lower || !upper) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG(
        "sdb_curve(): \"lower\" and \"upper\" must both bound coordinate ",
        index + 1, " or both leave it NULL"));
  }
  if (axis.family == CurveFamily::Inet) {
    const auto lo = ToInet(*lower);
    const auto hi = ToInet(*upper);
    if (lo && hi && lo->family == inet_terms::Family::V6 &&
        hi->family == inet_terms::Family::V6) {
      if (lo->network >= hi->network) {
        ThrowBadBounds(context, index, kInetBoundsNeed, *lower, *upper);
      }
      axis.range = CurveIpv6Range{.lo = lo->network, .hi = hi->network};
      return;
    }
  }
  const auto lo = ToRaw(axis, *lower);
  if (!lo) {
    ThrowBoundMismatch("lower bound", *lower, index, axis);
  }
  const auto hi = ToRaw(axis, *upper);
  if (!hi) {
    ThrowBoundMismatch("upper bound", *upper, index, axis);
  }
  if (axis.family == CurveFamily::Float) {
    if (!std::isfinite(lo->value) || !std::isfinite(hi->value) ||
        !(lo->value < hi->value)) {
      ThrowBadBounds(context, index, "finite bounds with lower < upper", *lower,
                     *upper);
    }
    if (!std::isfinite(hi->value - lo->value)) {
      ThrowBadBounds(context, index, "bounds with a finite difference", *lower,
                     *upper);
    }
    axis.range = CurveDoubleRange{.lo = lo->value, .hi = hi->value};
    return;
  }
  if (lo->key >= hi->key) {
    ThrowBadBounds(context, index,
                   axis.family == CurveFamily::Inet
                     ? kInetBoundsNeed
                     : std::string_view{"bounds with lower < upper"},
                   *lower, *upper);
  }
  axis.range = CurveKeyRange{.lo = lo->key, .hi = hi->key};
}

}  // namespace

std::optional<CurveKey> CurveBoundKey(const CurveAxis& axis,
                                      const duckdb::Value& bound) {
  if (axis.family == CurveFamily::Inet) {
    const auto inet = bound.type().id() == duckdb::LogicalTypeId::BLOB
                        ? DecodeInet(bound)
                        : ToInet(bound);
    if (!inet) {
      return std::nullopt;
    }
    return CurveKey{.key = InetAxisKey(axis, *inet)};
  }
  const auto raw = ToRaw(axis, bound);
  if (!raw) {
    return std::nullopt;
  }
  return CurveKey{
    .key = axis.family == CurveFamily::Float ? MapDouble(axis, raw->value)
                                             : MapKey(axis, raw->key),
    .step = uint64_t{1} << KeyShift(axis),
    .exact = raw->exact && !Normalized(axis),
  };
}

uint64_t CurveKeyPadding(const CurveAxis& axis) {
  return Normalized(axis) ? 0 : (uint64_t{1} << KeyShift(axis)) - 1;
}

std::unique_ptr<duckdb::FunctionData> CurveSpec::Copy() const {
  return std::make_unique<CurveSpec>(*this);
}

bool CurveSpec::Equals(const duckdb::FunctionData& other) const {
  const auto& spec = irs::utils::downCast<CurveSpec>(other);
  return options == spec.options && axes == spec.axes;
}

std::unique_ptr<CartesianSpec> BindCartesianSpec(
  duckdb::ClientContext& context, const duckdb::FunctionSignature& signature,
  std::vector<std::unique_ptr<duckdb::Expression>>& args) {
  ValidateGeometryCartesian(args.front()->GetReturnType(), "sdb_cartesian()");
  const CurveArguments input{context, signature, args, kCartesianFunction};
  auto spec = std::make_unique<CartesianSpec>();
  auto& options = spec->options;
  options.hilbert = input.Hilbert();
  options.max_level =
    input.Limit("max_level", 0, curve::kMaxLevel, options.max_level);
  options.max_cells =
    input.Limit("max_cells", 1, kMaxCartesianCells, options.max_cells);
  options.shape_cells =
    input.Limit("shape_cells", 1, kMaxCartesianCells, options.shape_cells);
  return spec;
}

std::unique_ptr<CurveSpec> BindCurveSpec(
  duckdb::ClientContext& context, const duckdb::FunctionSignature& signature,
  std::vector<std::unique_ptr<duckdb::Expression>>& args) {
  SDB_ASSERT(!args.empty());
  const auto& point = args[0]->GetReturnType();
  if (!duckdb::StructType::IsStruct(point) || irs::pg::IsInetOrCidr(point)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("sdb_curve(): the point must be a ROW of 2 to ",
                            sdb::curve::kMaxDimensions, " coordinates, got ",
                            point.ToString()));
  }
  const auto& coordinates = duckdb::StructType::GetChildTypes(point);
  const auto dimensions = coordinates.size();
  if (dimensions < 2 || dimensions > sdb::curve::kMaxDimensions) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("sdb_curve(): takes 2 to ", sdb::curve::kMaxDimensions,
              " coordinates, got ", dimensions));
  }
  auto spec = std::make_unique<CurveSpec>();
  auto& options = spec->options;
  options.dimensions = static_cast<uint32_t>(dimensions);
  for (uint32_t axis = 0; axis < options.dimensions; ++axis) {
    const auto& type = coordinates[axis].second;
    const auto family = CoordinateFamily(type);
    if (!family) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                      ERR_MSG("sdb_curve(): coordinate ", axis + 1, " must be ",
                              kCoordinateTypes, ", got ", type.ToString()));
    }
    spec->axes[axis].type = type;
    spec->axes[axis].family = *family;
  }
  const CurveArguments input{context, signature, args, kCurveFunction};
  options.hilbert = input.Hilbert();
  options.max_level =
    input.Limit("max_level", 1, sdb::curve::MaxLevel(options.dimensions), 0);
  const auto lower = input.Option("lower");
  const auto upper = input.Option("upper");
  bool normalized = false;
  for (uint32_t axis = 0; axis < options.dimensions; ++axis) {
    Normalize(context, spec->axes[axis], axis,
              BoundComponent(lower, "lower", axis, options.dimensions),
              BoundComponent(upper, "upper", axis, options.dimensions));
    normalized |= Normalized(spec->axes[axis]);
  }
  if (options.max_level == 0) {
    for (uint32_t axis = 0; axis < options.dimensions; ++axis) {
      options.max_level =
        std::max(options.max_level, AxisBits(spec->axes[axis]));
    }
    options.max_level = std::clamp(options.max_level, uint32_t{1},
                                   sdb::curve::MaxLevel(options.dimensions));
  }
  ReplaceOption(
    input.Argument("max_level"),
    duckdb::Value::INTEGER(static_cast<int32_t>(options.max_level)));
  if (!normalized) {
    ReplaceOption(input.Argument("lower"), duckdb::Value{});
    ReplaceOption(input.Argument("upper"), duckdb::Value{});
  }
  return spec;
}

std::span<const std::unique_ptr<duckdb::Expression>> CurveCoordinates(
  const duckdb::Expression& curve) {
  const auto& point =
    *irs::utils::downCast<duckdb::BoundFunctionExpression>(curve)
       .GetChildren()[0];
  if (point.GetExpressionClass() != duckdb::ExpressionClass::BOUND_FUNCTION) {
    return {};
  }
  const auto& constructor =
    irs::utils::downCast<duckdb::BoundFunctionExpression>(point);
  const auto name = constructor.Function().GetName().GetIdentifierName();
  if (name != kRowFunction && name != kStructPackFunction) {
    return {};
  }
  return constructor.GetChildren();
}

void EncodeCurveCodes(const CurveSpec& spec, duckdb::DataChunk& args,
                      duckdb::Vector& result) {
  const auto dimensions = spec.options.dimensions;
  for (uint32_t axis = 0; axis < dimensions; ++axis) {
    if (spec.axes[axis].family == CurveFamily::Null) {
      result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
      duckdb::ConstantVector::SetNull(result, true);
      return;
    }
  }
  const bool constant = args.AllConstant();
  const auto count = constant ? 1 : args.size();
  auto& point = args.data[0];
  point.Flatten();
  const auto& validity = duckdb::FlatVector::Validity(point);
  auto& coordinates = duckdb::StructVector::GetEntries(point);
  std::array<duckdb::RecursiveUnifiedVectorFormat, sdb::curve::kMaxDimensions>
    formats;
  for (uint32_t axis = 0; axis < dimensions; ++axis) {
    duckdb::Vector::RecursiveToUnifiedFormat(coordinates[axis], formats[axis]);
  }
  result.SetVectorType(duckdb::VectorType::FLAT_VECTOR);
  auto* out = duckdb::FlatVector::GetDataMutable<duckdb::string_t>(result);
  const auto size = sdb::curve::CodeSize(dimensions, spec.options.max_level);
  irs::Resolve<sdb::curve::DimensionAxis>(dimensions, [&]<uint32_t Dimensions> {
    sdb::curve::Point keys{};
    for (duckdb::idx_t row = 0; row < count; ++row) {
      bool valid = validity.RowIsValid(row);
      for (uint32_t axis = 0; axis < Dimensions && valid; ++axis) {
        const auto& unified = formats[axis].unified;
        valid = unified.validity.RowIsValid(unified.sel->get_index(row));
      }
      if (!valid) {
        duckdb::FlatVector::SetNull(result, row, true);
        continue;
      }
      for (uint32_t axis = 0; axis < Dimensions; ++axis) {
        keys[axis] = AxisKey(spec.axes[axis], formats[axis], row);
      }
      const auto code = sdb::curve::LeafCode<Dimensions>(keys, spec.options);
      out[row] = duckdb::StringVector::AddStringOrBlob(
        result, reinterpret_cast<const char*>(code.data()), size);
    }
  });
  if (constant) {
    result.SetVectorType(duckdb::VectorType::CONSTANT_VECTOR);
  }
}

}  // namespace sdb::connector
