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

#include "server/formats/values/deserialize.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/cleanup/cleanup.h>
#include <absl/numeric/int128.h>
#include <absl/strings/ascii.h>
#include <absl/strings/escaping.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <simdutf.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/cast/geo.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/geometry.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/types/operator/add.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/operator/coarsen_timestamp.hpp"
#include "iresearch/types/operator/decimal_cast.hpp"
#include "iresearch/types/text/parse.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/error/conversion_exception.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/geo/sphere.hpp"
#include "iresearch/utils/icu/datetime/helpers.hpp"
#include "iresearch/utils/icu/datetime/zone_lut_cache.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/string.hpp"
#include "iresearch/vector/struct.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/session.hpp"
#include "server/catalog/system/session.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/formats/csv/fields.hpp"
#include "server/formats/values/input_error.hpp"
#include "server/function/scalar/timestamptz/date_func.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/function/types/char.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/inet.hpp"
#include "server/function/types/ip_address.hpp"
#include "server/function/types/json.hpp"
#include "server/function/types/mac.hpp"
#include "server/function/types/money.hpp"
#include "server/function/types/pg_lsn.hpp"
#include "server/function/types/range.hpp"
#include "server/function/types/tid.hpp"
#include "server/function/types/vector.hpp"
#include "server/session/connection_context.hpp"

namespace irs::pg {

void VectorSink::Tsquery(std::string_view text) {
  sdb::connector::WriteTSQueryRow(
    vec, row, sdb::connector::TSQueryPartsForType(vec.GetType(), text));
}

void ValueSink::Tsquery(std::string_view text) {
  out = sdb::connector::MakeTSQueryValue(type, text);
}

duckdb::TextParsed VectorSink::ByteaText(std::string_view text) {
  using PG = duckdb::TextForm::Postgres;
  const auto capacity =
    duckdb::TextParse::BlobCapacity<PG>(text.data(), text.size());
  auto target = duckdb::StringVector::EmptyString(vec, capacity);
  duckdb::idx_t bytes = 0;
  const auto parsed = duckdb::TextParse::Blob<PG>(
    text.data(), text.size(), target.GetDataWriteable(), bytes);
  if (!parsed.Ok()) {
    return parsed;
  }
  target.SetSizeAndFinalize(static_cast<uint32_t>(bytes), capacity);
  duckdb::FlatVector::GetDataMutable<duckdb::string_t>(vec)[row] = target;
  return parsed;
}

duckdb::TextParsed ValueSink::ByteaText(std::string_view text) {
  using PG = duckdb::TextForm::Postgres;
  duckdb::TextParsed parsed{duckdb::TextFailure::NONE, 0};
  std::string bytes;
  bytes.resize_and_overwrite(
    duckdb::TextParse::BlobCapacity<PG>(text.data(), text.size()),
    [&](char* data, size_t) {
      duckdb::idx_t written = 0;
      parsed =
        duckdb::TextParse::Blob<PG>(text.data(), text.size(), data, written);
      return parsed.Ok() ? written : 0;
    });
  if (parsed.Ok()) {
    out = duckdb::Value::BLOB_RAW(std::move(bytes));
  }
  return parsed;
}

namespace {

// Decode cores are the deserialize twin of the serialize framework's leaf
// cores: each is a struct exposing
//   template<typename Sink> static bool Decode(DeserializeContext&,
//                                              std::string_view, Sink&)
// that reads one wire field into the sink and returns false on malformed input.
// SelectDecoder picks the binary or text core by wire format -- the twin of
// serialize's SelectFieldSerializer.

// ===========================================================================
// Binary leaf cores
// ===========================================================================

// Fixed-width big-endian load with an optional narrowing/widening cast: the
// int/float family. Wire is the on-wire width (PG sends the small/unsigned
// types in the next-larger signed slot); Logical is what the column stores.
template<typename Logical, typename Wire = Logical>
struct LoadBin {
  using Element = Logical;
  static constexpr size_t kElementBytes = sizeof(int32_t) + sizeof(Wire);

  static bool DecodeAll(const char* data, Logical* out, duckdb::idx_t count) {
    bool valid = true;
    for (duckdb::idx_t i = 0; i < count; ++i, data += kElementBytes) {
      const auto wire = absl::big_endian::Load<Wire>(data + sizeof(int32_t));
      valid &= absl::big_endian::Load<uint32_t>(data) == sizeof(Wire);
      if constexpr (std::is_integral_v<Logical>) {
        valid &= std::in_range<Logical>(wire);
      }
      out[i] = static_cast<Logical>(wire);
    }
    return valid;
  }

  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != sizeof(Wire)) {
      return false;
    }
    const auto wire = absl::big_endian::Load<Wire>(data.data());
    if constexpr (std::is_integral_v<Logical>) {
      if (!std::in_range<Logical>(wire)) {
        return false;
      }
    }
    sink.Fixed(static_cast<Logical>(wire));
    return true;
  }
};

struct BoolBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 1) {
      return false;
    }
    sink.Fixed(data[0] != 0);
    return true;
  }
};

template<typename Bin>
struct ValidTextBin {
  template<typename Sink>
  IRS_FORCE_INLINE static bool Decode(DeserializeContext& context,
                                      std::string_view data, Sink& sink) {
    if (!context.trusted_text &&
        !simdutf::validate_utf8_text(data.data(), data.size())) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                      ERR_MSG(duckdb::CopyInvalidUtf8(data)));
    }
    return Bin::Decode(context, data, sink);
  }
};

struct VarcharBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    sink.Varchar(data);
    return true;
  }
};

constexpr char kJsonbVersion = 1;

struct JsonText {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    ValidateJson(context.Json(), data);
    sink.Varchar(data);
    return true;
  }
};

struct JsonBin {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    if (data.starts_with(kJsonbVersion)) {
      data.remove_prefix(1);
    }
    return JsonText::Decode(context, data, sink);
  }
};

struct BlobBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    sink.Blob(duckdb::string_t::Unsafe(data));
    return true;
  }
};

bool TimestampFromWire(int64_t us, duckdb::timestamp_t& ts) {
  if (us == std::numeric_limits<int64_t>::max()) {
    ts = duckdb::timestamp_t::infinity();
    return true;
  }
  if (us == std::numeric_limits<int64_t>::min()) {
    ts = duckdb::timestamp_t::ninfinity();
    return true;
  }
  return duckdb::TryAddOperator::Operation(us, kGapUs, ts.value) &&
         ts.IsFinite();
}

template<typename Write>
struct WireTimestampBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 8) {
      return false;
    }
    const auto us = absl::big_endian::Load<int64_t>(data.data());
    duckdb::timestamp_t ts;
    if (!TimestampFromWire(us, ts) || !Write::Apply(ts, sink)) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                      ERR_MSG(duckdb::CoarsenTimestamp::kOutOfRange));
    }
    return true;
  }
};

struct WriteTimestamp {
  template<typename Sink>
  static bool Apply(duckdb::timestamp_t ts, Sink& sink) {
    sink.Fixed(ts);
    return true;
  }
};

struct WriteTimestampTz {
  template<typename Sink>
  static bool Apply(duckdb::timestamp_t ts, Sink& sink) {
    sink.Fixed(duckdb::timestamp_tz_t{ts.value});
    return true;
  }
};

using TimestampBin = WireTimestampBin<WriteTimestamp>;
using TimestampTzBin = WireTimestampBin<WriteTimestampTz>;

struct TimeBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 8) {
      return false;
    }
    const auto us = absl::big_endian::Load<int64_t>(data.data());
    if (!duckdb::Time::InDay(us, duckdb::Interval::MICROS_PER_DAY)) {
      return false;
    }
    sink.Fixed(duckdb::dtime_t{us});
    return true;
  }
};

struct TimeTzBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 12) {
      return false;
    }
    const auto us = absl::big_endian::Load<int64_t>(data.data());
    // PG zone is seconds WEST; DuckDB offset() is seconds EAST -- negate.
    const auto pg_zone = absl::big_endian::Load<int32_t>(data.data() + 8);
    if (!duckdb::Time::InDay(us, duckdb::Interval::MICROS_PER_DAY) ||
        pg_zone < duckdb::dtime_tz_t::MIN_OFFSET ||
        pg_zone > duckdb::dtime_tz_t::MAX_OFFSET) {
      return false;
    }
    sink.Fixed(duckdb::dtime_tz_t{duckdb::dtime_t{us}, -pg_zone});
    return true;
  }
};

struct DateBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 4) {
      return false;
    }
    const auto days = absl::big_endian::Load<int32_t>(data.data());
    duckdb::date_t result;
    if (days == std::numeric_limits<int32_t>::max()) {
      result = duckdb::date_t::infinity();
    } else if (days == std::numeric_limits<int32_t>::min()) {
      result = duckdb::date_t::ninfinity();
    } else {
      const int64_t shifted = int64_t{days} + kGapDays;
      if (!std::in_range<int32_t>(shifted)) {
        return false;
      }
      result = duckdb::date_t(static_cast<int32_t>(shifted));
      if (!result.IsFinite()) {
        return false;
      }
    }
    sink.Fixed(result);
    return true;
  }
};

// Scaled timestamp/time variants normalize to PG micros on the wire, so reverse
// the serializer's scaling. Text reuses DuckDB's string casts, which parse the
// column's exact precision (the generic varchar cast would lose sub-second).
template<typename T>
struct WriteTimestampRounded {
  template<typename Sink>
  static bool Apply(duckdb::timestamp_t ts, Sink& sink) {
    T rounded;
    if (!duckdb::CoarsenTimestamp::Operation(ts, rounded)) {
      return false;
    }
    sink.Fixed(rounded);
    return true;
  }
};

template<typename T>
struct WriteTimestampNanos {
  template<typename Sink>
  static bool Apply(duckdb::timestamp_t ts, Sink& sink) {
    duckdb::timestamp_ns_t ns;
    if (!duckdb::Timestamp::TryFromTimestampNanos(ts, 0, ns)) {
      return false;
    }
    sink.Fixed(T(ns.value));
    return true;
  }
};

using TimestampSecBin =
  WireTimestampBin<WriteTimestampRounded<duckdb::timestamp_sec_t>>;
using TimestampMsBin =
  WireTimestampBin<WriteTimestampRounded<duckdb::timestamp_ms_t>>;
using TimestampNsBin =
  WireTimestampBin<WriteTimestampNanos<duckdb::timestamp_ns_t>>;
using TimestampTzNsBin =
  WireTimestampBin<WriteTimestampNanos<duckdb::timestamp_tz_ns_t>>;

struct TimeNsBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 8) {
      return false;
    }
    const auto us = absl::big_endian::Load<int64_t>(data.data());
    if (!duckdb::Time::InDay(us, duckdb::Interval::MICROS_PER_DAY)) {
      return false;
    }
    sink.Fixed(duckdb::dtime_ns_t(us * 1000));
    return true;
  }
};

struct UuidBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 16) {
      return false;
    }
    sink.Uuid(duckdb::BaseUUID::FromBlob(
      reinterpret_cast<duckdb::const_data_ptr_t>(data.data())));
    return true;
  }
};

struct IntervalBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 16) {
      return false;
    }
    duckdb::interval_t interval;
    interval.micros =
      static_cast<int64_t>(absl::big_endian::Load64(data.data()));
    interval.days =
      static_cast<int32_t>(absl::big_endian::Load32(data.data() + 8));
    interval.months =
      static_cast<int32_t>(absl::big_endian::Load32(data.data() + 12));
    sink.Fixed(interval);
    return true;
  }
};

constexpr uint16_t kNumericPositive = 0x0000;
constexpr uint16_t kNumericNegative = 0x4000;
constexpr uint16_t kNumericNaN = 0xC000;
constexpr uint16_t kNumericPositiveInfinity = 0xD000;
constexpr uint16_t kNumericNegativeInfinity = 0xF000;
constexpr uint16_t kNumericDscaleMask = 0x3FFF;
constexpr uint16_t kNumericBase = 10000;
constexpr int kNumericDigitPow10[] = {1, 10, 100, 1000};

struct PgNumeric {
  int16_t weight;
  uint16_t sign;
  uint16_t dscale;
  std::string_view digits;
};

[[noreturn]] void ThrowNumericTruncated() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROTOCOL_VIOLATION),
                  ERR_MSG("insufficient data left in message"));
}

bool ReadPgNumeric(std::string_view data, PgNumeric& value) {
  constexpr size_t kHeader = 4 * sizeof(uint16_t);
  if (data.size() < kHeader) {
    ThrowNumericTruncated();
  }
  const char* const bytes = data.data();
  const uint16_t ndigits = absl::big_endian::Load16(bytes);
  value.weight = static_cast<int16_t>(absl::big_endian::Load16(bytes + 2));
  value.sign = absl::big_endian::Load16(bytes + 4);
  if (value.sign != kNumericPositive && value.sign != kNumericNegative &&
      value.sign != kNumericNaN && value.sign != kNumericPositiveInfinity &&
      value.sign != kNumericNegativeInfinity) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("invalid sign in external \"numeric\" value"));
  }
  value.dscale = absl::big_endian::Load16(bytes + 6);
  if ((value.dscale & kNumericDscaleMask) != value.dscale) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                    ERR_MSG("invalid scale in external \"numeric\" value"));
  }
  const size_t end = kHeader + size_t{ndigits} * sizeof(uint16_t);
  if (data.size() < end) {
    ThrowNumericTruncated();
  }
  for (size_t at = kHeader; at < end; at += sizeof(uint16_t)) {
    if (absl::big_endian::Load16(bytes + at) >= kNumericBase) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_BINARY_REPRESENTATION),
                      ERR_MSG("invalid digit in external \"numeric\" value"));
    }
  }
  value.digits = data.substr(kHeader, end - kHeader);
  return end == data.size();
}

uint64_t SmallNumericMagnitude(const PgNumeric& value, int32_t scale) {
  const auto ndigits = static_cast<int32_t>(value.digits.size() / 2);
  const int32_t dscale = value.dscale;
  uint64_t acc = 0;
  uint32_t round_digit = 0;
  for (int32_t i = 0; i < ndigits; ++i) {
    uint32_t group = absl::big_endian::Load16(value.digits.data() + i * 2);
    const int32_t exponent = 4 * (value.weight - i);
    const int32_t below = -dscale - exponent;
    if (below >= 4) {
      group = 0;
    } else if (below > 0) {
      group = static_cast<uint32_t>(group / duckdb::PowerOfTen(below) *
                                    duckdb::PowerOfTen(below));
    }
    const int32_t target = exponent + scale;
    if (target >= 0) {
      acc += group * duckdb::PowerOfTen(target);
    } else if (target > -4) {
      acc += group / duckdb::PowerOfTen(-target);
      round_digit =
        static_cast<uint32_t>(group / duckdb::PowerOfTen(-target - 1) % 10);
    } else if (target == -4) {
      round_digit = group / 1000;
    }
  }
  return acc + (round_digit >= 5 ? 1 : 0);
}

// PG NUMERIC binary -> an unsigned magnitude (a base-10 integer scaled by
// `scale`); the inverse of WriteAsNumericBinary. The wire is base-10000 digit
// groups, most significant first, at power-of-10000 `weight`. uint128 holds
// the full range -- a signed int128 cannot represent 2^127, the magnitude of
// HUGEINT's minimum.
bool PgNumericMagnitude(const PgNumeric& value, int32_t scale,
                        absl::uint128& magnitude) {
  const auto ndigits = static_cast<int32_t>(value.digits.size() / 2);
  const int32_t weight = value.weight;
  const int32_t dscale = value.dscale;
  if (4 * (weight + 1) + scale <= 19) {
    magnitude = SmallNumericMagnitude(value, scale);
    return true;
  }
  // Accumulate value*10^scale MSB-first, taking only the decimal digits at
  // exponent >= -scale; the running total never exceeds the final magnitude
  // (concat-then-divide would overflow uint128 on a full-precision
  // DECIMAL(38)). The first digit below -scale feeds half-away-from-zero
  // rounding.
  constexpr auto kMax = std::numeric_limits<absl::uint128>::max();
  constexpr auto kMaxTenth =
    absl::MakeUint128(0x1999999999999999, 0x9999999999999999);
  absl::uint128 acc = 0;
  const bool checked = 4 * (weight + 1) + scale > 38;
  int round_digit = 0;
  bool have_round = false;
  for (int32_t i = 0; i < ndigits; ++i) {
    const uint16_t group =
      absl::big_endian::Load16(value.digits.data() + i * 2);
    for (int k = 3; k >= 0; --k) {
      const int exponent = 4 * (weight - i) + k;
      const int target = exponent + scale;
      const int digit =
        exponent < -dscale ? 0 : (group / kNumericDigitPow10[k]) % 10;
      if (target >= 0) {
        if (checked && (acc > kMaxTenth || (acc == kMaxTenth && digit > 5))) {
          return false;
        }
        acc = acc * 10 + digit;
      } else if (target == -1 && !have_round) {
        round_digit = digit;
        have_round = true;
      }
    }
  }
  // Trailing zeros when the least significant group digit sits above -scale.
  for (int z = 4 * (weight - ndigits + 1) + scale; z > 0 && acc != 0; --z) {
    if (acc > kMaxTenth) {
      return false;
    }
    acc *= 10;
  }
  if (have_round && round_digit >= 5) {
    if (acc == kMax) {
      return false;
    }
    ++acc;
  }
  magnitude = acc;
  return true;
}

// Two's-complement 128-bit pattern, range-checked: a positive magnitude must
// fit 2^127-1, a negative one 2^127 (HUGEINT's minimum).
bool MagnitudeToHugeint(bool negative, absl::uint128 magnitude,
                        duckdb::hugeint_t& out) {
  const absl::uint128 limit = absl::uint128{1} << 127;
  if (negative ? magnitude > limit : magnitude >= limit) {
    return false;
  }
  const absl::uint128 bits =
    negative ? absl::uint128{0} - magnitude : magnitude;
  out = duckdb::hugeint_t{static_cast<int64_t>(absl::Uint128High64(bits)),
                          absl::Uint128Low64(bits)};
  return true;
}

std::string PgNumericText(const PgNumeric& value) {
  if (value.sign == kNumericNaN) {
    return "NaN";
  }
  if (value.sign == kNumericPositiveInfinity) {
    return "Infinity";
  }
  if (value.sign == kNumericNegativeInfinity) {
    return "-Infinity";
  }
  const auto ndigits = static_cast<int32_t>(value.digits.size() / 2);
  const auto group = [&](int32_t i) -> uint16_t {
    return i < 0 || i >= ndigits
             ? 0
             : absl::big_endian::Load16(value.digits.data() + i * 2);
  };
  std::string text = value.sign == kNumericNegative ? "-" : "";
  if (value.weight < 0) {
    text += '0';
  }
  for (int32_t i = 0; i <= value.weight; ++i) {
    if (i == 0) {
      absl::StrAppend(&text, group(i));
    } else {
      absl::StrAppend(&text, absl::Dec(group(i), absl::kZeroPad4));
    }
  }
  if (value.dscale > 0) {
    text += '.';
    const auto end = text.size() + value.dscale;
    for (int32_t i = value.weight + 1; text.size() < end; ++i) {
      absl::StrAppend(&text, absl::Dec(group(i), absl::kZeroPad4));
    }
    text.resize(end);
  }
  return text;
}

bool IsFinite(const PgNumeric& value) {
  return value.sign == kNumericPositive || value.sign == kNumericNegative;
}

enum class PgDecimalRead : uint8_t {
  Malformed,
  Value,
  Null,
};

PgDecimalRead PgDecimalMagnitude(const DeserializeContext& context,
                                 std::string_view data,
                                 const duckdb::LogicalType& type,
                                 bool& negative, absl::uint128& magnitude) {
  PgNumeric value;
  if (!ReadPgNumeric(data, value)) {
    return PgDecimalRead::Malformed;
  }
  if (value.sign == kNumericNaN && context.numeric_nan_as_null) {
    return PgDecimalRead::Null;
  }
  const auto& decimal =
    irs::utils::downCast<duckdb::DecimalTypeInfo>(type.GetTypeInfo());
  const auto& limit = duckdb::Hugeint::POWERS_OF_TEN[decimal.width];
  if (!IsFinite(value) ||
      !PgNumericMagnitude(value, decimal.scale, magnitude) ||
      magnitude >=
        absl::MakeUint128(static_cast<uint64_t>(limit.upper), limit.lower)) {
    THROW_SQL_ERROR(
      ERR_CODE(value.sign == kNumericNaN ? ERRCODE_FEATURE_NOT_SUPPORTED
                                         : ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
      ERR_MSG("Could not cast value ", PgNumericText(value), " to ",
              type.ToString()));
  }
  negative = value.sign == kNumericNegative;
  return PgDecimalRead::Value;
}

template<typename Type>
[[noreturn]] void ThrowIntegerCastError(const PgNumeric& value, Type type) {
  THROW_SQL_ERROR(ERR_CODE(IsFinite(value) ? ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
                                           : ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Failed to cast decimal value ", PgNumericText(value),
                          " to type ", magic_enum::enum_name(type)));
}

bool PgIntegerMagnitude(std::string_view data, duckdb::PhysicalType type,
                        PgNumeric& value, absl::uint128& magnitude) {
  if (!ReadPgNumeric(data, value)) {
    return false;
  }
  if (!IsFinite(value) || !PgNumericMagnitude(value, 0, magnitude)) {
    ThrowIntegerCastError(value, type);
  }
  return true;
}

template<typename Phys>
struct DecimalIntBin {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    const auto& type = sink.Type();
    bool negative;
    absl::uint128 magnitude;
    switch (PgDecimalMagnitude(context, data, type, negative, magnitude)) {
      case PgDecimalRead::Malformed:
        return false;
      case PgDecimalRead::Null:
        sink.SetNull();
        return true;
      case PgDecimalRead::Value:
        break;
    }
    const auto value = static_cast<int64_t>(absl::Uint128Low64(magnitude));
    const auto& decimal =
      irs::utils::downCast<duckdb::DecimalTypeInfo>(type.GetTypeInfo());
    sink.template Decimal<Phys>(static_cast<Phys>(negative ? -value : value),
                                decimal.width, decimal.scale);
    return true;
  }
};

struct DecimalHugeintBin {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    const auto& type = sink.Type();
    bool negative;
    absl::uint128 magnitude;
    switch (PgDecimalMagnitude(context, data, type, negative, magnitude)) {
      case PgDecimalRead::Malformed:
        return false;
      case PgDecimalRead::Null:
        sink.SetNull();
        return true;
      case PgDecimalRead::Value:
        break;
    }
    duckdb::hugeint_t value;
    if (!MagnitudeToHugeint(negative, magnitude, value)) {
      return false;
    }
    const auto& decimal =
      irs::utils::downCast<duckdb::DecimalTypeInfo>(type.GetTypeInfo());
    sink.template Decimal<duckdb::hugeint_t>(value, decimal.width,
                                             decimal.scale);
    return true;
  }
};

struct HugeintBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    PgNumeric numeric;
    absl::uint128 magnitude;
    duckdb::hugeint_t value;
    if (!PgIntegerMagnitude(data, duckdb::PhysicalType::INT128, numeric,
                            magnitude)) {
      return false;
    }
    if (!MagnitudeToHugeint(numeric.sign == kNumericNegative, magnitude,
                            value)) {
      ThrowIntegerCastError(numeric, duckdb::PhysicalType::INT128);
    }
    sink.Fixed(value);
    return true;
  }
};

struct UhugeintBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    PgNumeric numeric;
    absl::uint128 magnitude;
    if (!PgIntegerMagnitude(data, duckdb::PhysicalType::UINT128, numeric,
                            magnitude)) {
      return false;
    }
    if (numeric.sign == kNumericNegative && magnitude != 0) {
      ThrowIntegerCastError(numeric, duckdb::PhysicalType::UINT128);
    }
    sink.Fixed(duckdb::uhugeint_t{absl::Uint128High64(magnitude),
                                  absl::Uint128Low64(magnitude)});
    return true;
  }
};

struct UbigintBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    PgNumeric numeric;
    absl::uint128 magnitude;
    if (!PgIntegerMagnitude(data, duckdb::PhysicalType::UINT64, numeric,
                            magnitude)) {
      return false;
    }
    if ((numeric.sign == kNumericNegative && magnitude != 0) ||
        magnitude > absl::uint128{std::numeric_limits<uint64_t>::max()}) {
      ThrowIntegerCastError(numeric, duckdb::PhysicalType::UINT64);
    }
    sink.Fixed(static_cast<uint64_t>(absl::Uint128Low64(magnitude)));
    return true;
  }
};

// ===========================================================================
// Text leaf cores
// ===========================================================================

struct BoolText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    bool value = false;
    if (!duckdb::TryCastStringBool(data.data(), data.size(), value,
                                   /*strict=*/false)) {
      return false;
    }
    sink.Fixed(value);
    return true;
  }
};

const char* ReadLimit(const DeserializeContext& ctx, std::string_view data) {
  return data.data() +
         (ctx.string_t_fields
            ? std::max<size_t>(data.size(), duckdb::string_t::INLINE_LENGTH)
            : data.size());
}

template<typename T>
duckdb::TextParsed ParsePgText(const DeserializeContext& ctx,
                               std::string_view data, T& out) {
  using PG = duckdb::TextForm::Postgres;
  if constexpr (duckdb::TextParse::INTEGER<T> || std::is_floating_point_v<T>) {
    return duckdb::TextParse::Number<PG>(data.data(), data.size(),
                                         ReadLimit(ctx, data), '.', out);
  } else if constexpr (std::is_same_v<T, duckdb::date_t>) {
    return duckdb::TextParse::Date<PG>(data.data(), data.size(), out);
  } else if constexpr (std::is_same_v<T, duckdb::dtime_t> ||
                       std::is_same_v<T, duckdb::dtime_ns_t>) {
    return duckdb::TextParse::Time<PG>(data.data(), data.size(), out);
  } else {
    return duckdb::TextParse::Timestamp<PG>(data.data(), data.size(), out);
  }
}

template<typename T>
struct PgText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    T value;
    const auto parsed = ParsePgText(ctx, data, value);
    if (!parsed.Ok() && parsed.failure != duckdb::TextFailure::OFFSET) {
      ctx.failure.parsed = parsed;
      return false;
    }
    sink.Fixed(value);
    return true;
  }
};

struct MoneyText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    duckdb::hugeint_t value;
    if (const auto error = TryParseMoney(data, value)) {
      ctx.failure.parsed = {error->errcode == ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE
                              ? duckdb::TextFailure::RANGE
                              : duckdb::TextFailure::SYNTAX,
                            0};
      return false;
    }
    sink.Fixed(value);
    return true;
  }
};

template<auto Read>
struct ReadFixed {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    const auto value = Read(data);
    if (!value) {
      return false;
    }
    sink.Fixed(*value);
    return true;
  }
};

template<typename T, auto Parse>
struct ParseFixed {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    T value = 0;
    if (Parse(data, value)) {
      return false;
    }
    sink.Fixed(value);
    return true;
  }
};

struct XmlIn {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    if (auto error = CheckXml(data, context.SessionXmlOption())) {
      THROW_SQL_ERROR_FROM_DATA(std::move(*error));
    }
    sink.Varchar(data);
    return true;
  }
};

struct CharBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    if (data.size() != 1) {
      return false;
    }
    char buffer[kCharText];
    sink.Varchar(
      {buffer, WriteChar(static_cast<uint8_t>(data.front()), buffer)});
    return true;
  }
};

struct CharText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    char buffer[kCharText];
    sink.Varchar({buffer, WriteChar(CharIn(data), buffer)});
    return true;
  }
};

struct VarcharText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    sink.Varchar(data);
    return true;
  }
};

struct BlobText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    if (!data.contains('\\')) {
      sink.Blob(duckdb::string_t::Unsafe(data));
      return true;
    }
    const auto parsed = sink.ByteaText(data);
    if (parsed.Ok()) {
      return true;
    }
    ctx.failure.parsed = parsed;
    return false;
  }
};

std::unique_ptr<duckdb::Calendar> MakeCalendar(
  std::unique_ptr<duckdb::TimeZone> tz) {
  if (!tz) {
    return nullptr;
  }
  return duckdb::Calendar::TryCreate({}, std::move(tz));
}

}  // namespace

duckdb::Calendar* DeserializeContext::CalendarFor(std::string_view tz_name) {
  auto it = named_calendars.try_emplace(tz_name, nullptr).first;
  if (it->second) {
    return it->second.get();
  }
  it->second = MakeCalendar(duckdb::ICUHelpers::TryGetInputTimeZone(tz_name));
  return it->second.get();
}

XmlOption DeserializeContext::SessionXmlOption() {
  if (!xml_option) {
    xml_option = duckdb::Settings::Get<"xmloption", XmlOption>(*client);
  }
  return *xml_option;
}

void FillDeserializeContext(duckdb::ClientContext& client,
                            DeserializeContext& context) {
  context.client = &client;
  const auto now = duckdb::Calendar::GetNow();
  const auto now_us = now * duckdb::Interval::MICROS_PER_MSEC;
  context.today =
    duckdb::timestamp_t{now_us - now_us % duckdb::Interval::MICROS_PER_DAY};
  context.xml_option.reset();
  duckdb::Value value;
  if (!sdb::ConnectionContext::Get(client).TryGetCurrentSetting("TimeZone",
                                                                value) ||
      value.IsNull()) {
    context.session_calendar.reset();
    return;
  }
  const auto tz_name = value.ToString();
  context.session_lut.reset();
  if (IsUtcTimeZoneName(tz_name)) {
    context.session_calendar.reset();
  } else {
    context.session_calendar =
      MakeCalendar(duckdb::ICUHelpers::TryGetTimeZone(tz_name));
    if (context.session_calendar) {
      context.today = duckdb::ICUDateFunc::LocalToday(
        context.session_calendar->GetTimeZone(), now);
    }
    if (context.session_calendar &&
        std::strcmp(context.session_calendar->GetType(), "gregorian") == 0) {
      context.session_lut =
        duckdb::ZoneLUT::Get(context.session_calendar->GetTimeZone());
    }
  }
}

namespace {

inline bool ConvertTimestampTzText(DeserializeContext& ctx,
                                   std::string_view data,
                                   duckdb::timestamp_t& result,
                                   int32_t* nanos = nullptr) {
  bool has_offset = false;
  bool month_range = false;
  duckdb::string_t tz_name{};
  const auto converted = duckdb::Timestamp::TryConvertTimestampTZ(
    data.data(), data.size(), result, /*use_offset=*/true, has_offset, tz_name,
    nanos, false, &month_range);
  if (converted != duckdb::TimestampCastResult::SUCCESS) {
    ctx.failure.parsed = {converted != duckdb::TimestampCastResult::ERROR_RANGE
                            ? duckdb::TextFailure::SYNTAX
                          : month_range ? duckdb::TextFailure::MONTH
                                        : duckdb::TextFailure::RANGE,
                          0};
    return false;
  }
  if (has_offset || !result.IsFinite()) {
    return true;
  }
  duckdb::Calendar* calendar = nullptr;
  if (tz_name.GetSize() != 0) {
    calendar = ctx.CalendarFor(tz_name.AsView());
    if (!calendar) {
      return false;
    }
  } else {
    // No zone in the text: interpret in the session zone (null = UTC).
    int64_t instant = 0;
    if (ctx.session_lut && ctx.session_lut->TryResolve(result.value, instant)) {
      result = duckdb::timestamp_t{instant};
      return true;
    }
    calendar = ctx.session_calendar.get();
  }
  if (calendar) {
    try {
      result = duckdb::timestamp_t{
        duckdb::ICUDateFunc::FromNaive(calendar, result).value};
    } catch (const std::exception&) {
      return false;
    }
  }
  return true;
}

struct TimestampTzText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    duckdb::timestamp_t result;
    if (!ConvertTimestampTzText(ctx, data, result)) {
      return false;
    }
    sink.Fixed(duckdb::timestamp_tz_t{result});
    return true;
  }
};

struct TimestampTzNsText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    duckdb::timestamp_t result;
    int32_t nanos = 0;
    if (!ConvertTimestampTzText(ctx, data, result, &nanos)) {
      return false;
    }
    duckdb::timestamp_ns_t ns;
    if (!duckdb::Timestamp::TryFromTimestampNanos(result, nanos, ns)) {
      return false;
    }
    sink.Fixed(duckdb::timestamp_tz_ns_t{ns});
    return true;
  }
};

struct TimeTzText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    duckdb::dtime_tz_t result;
    duckdb::idx_t pos = 0;
    bool has_offset = false;
    duckdb::string_t zone{};
    std::optional<duckdb::timestamp_t> local;
    if (!duckdb::Time::TryConvertTimeTZ(data.data(), data.size(), pos, result,
                                        has_offset, zone, local)) {
      return false;
    }
    if (!has_offset) {
      int32_t offset = 0;
      if (zone.GetSize() != 0 || ctx.session_calendar) {
        auto* calendar = zone.GetSize() != 0 ? ctx.CalendarFor(zone.AsView())
                                             : ctx.session_calendar.get();
        const auto at =
          local ? *local
                : duckdb::timestamp_t{ctx.today.value + result.time().value};
        if (!calendar ||
            !duckdb::ICUDateFunc::TryGetTimeTZInputOffset(
              calendar->GetTimeZone(), zone.AsView(), at, local.has_value(),
              offset) ||
            offset < duckdb::dtime_tz_t::MIN_OFFSET ||
            offset > duckdb::dtime_tz_t::MAX_OFFSET) {
          return false;
        }
      }
      result = duckdb::dtime_tz_t{result.time(), offset};
    }
    sink.Fixed(result);
    return true;
  }
};

struct UuidText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    duckdb::hugeint_t result;
    if (!duckdb::UUID::FromCString(data.data(), data.size(), result)) {
      return false;
    }
    sink.Uuid(result);
    return true;
  }
};

template<typename Phys>
struct DecimalText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    if (ctx.numeric_nan_as_null && data == "NaN") {
      sink.SetNull();
      return true;
    }
    const auto& decimal =
      irs::utils::downCast<duckdb::DecimalTypeInfo>(sink.Type().GetTypeInfo());
    const auto width = decimal.width;
    const auto scale = decimal.scale;
    Phys result;
    const auto parsed =
      duckdb::TextParse::Decimal(data.data(), data.size(), ReadLimit(ctx, data),
                                 '.', width, scale, result);
    if (!parsed.Ok()) {
      ctx.failure.parsed = parsed;
      return false;
    }
    sink.template Decimal<Phys>(result, width, scale);
    return true;
  }
};

struct IntervalText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    duckdb::interval_t result;
    if (!duckdb::Interval::FromCString(data.data(), data.size(), result,
                                       nullptr, /*strict=*/true)) {
      return false;
    }
    sink.Fixed(result);
    return true;
  }
};

// ===========================================================================
// Format-shared cores
// ===========================================================================

// ENUM binary and text are identical on the wire: the label bytes, resolved to
// the dictionary ordinal and stored at the enum's physical width.
struct EnumCore {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    const auto& type = sink.Type();
    const auto pos =
      duckdb::EnumType::GetPos(type, duckdb::string_t::Unsafe(data));
    if (pos < 0) {
      return false;
    }
    switch (duckdb::EnumType::GetPhysicalType(type)) {
      case duckdb::PhysicalType::UINT8:
        sink.template Enum<uint8_t>(static_cast<uint8_t>(pos));
        return true;
      case duckdb::PhysicalType::UINT16:
        sink.template Enum<uint16_t>(static_cast<uint16_t>(pos));
        return true;
      case duckdb::PhysicalType::UINT32:
        sink.template Enum<uint32_t>(static_cast<uint32_t>(pos));
        return true;
      default:
        return false;
    }
  }
};

struct BitText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    return sink.Bit(data);
  }
};

struct BitBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    // PG bit binary: int32 nbits + ceil(nbits/8) bytes, bits MSB-first from
    // bit 0 with trailing zero padding in the last byte. Read them out into a
    // "0101" string and let the bit cast build the DuckDB bitstring.
    if (data.size() < 4) {
      return false;
    }
    const auto nbits = absl::big_endian::Load<int32_t>(data.data());
    if (nbits < 0) {
      return false;
    }
    const size_t nbytes = (static_cast<size_t>(nbits) + 7) / 8;
    if (data.size() < 4 + nbytes) {
      return false;
    }
    std::string bits;
    bits.reserve(static_cast<size_t>(nbits));
    for (int32_t b = 0; b < nbits; ++b) {
      const auto byte = static_cast<uint8_t>(data[4 + b / 8]);
      bits += ((byte >> (7 - b % 8)) & 1) ? '1' : '0';
    }
    return sink.Bit(bits);
  }
};

// Types without a dedicated decoder (e.g. VARIANT): text routes through the
// generic string->type cast, the same path PG's input functions take for exotic
// types. Binary has no portable recv format here, so it is rejected -- matching
// PG, which errors rather than coercing on a binary type mismatch.
struct DefaultText {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    auto casted = duckdb::Value{data}.DefaultTryCastAs(
      sink.Type(), /*error_message=*/nullptr, /*strict=*/true);
    if (!casted) {
      return false;
    }
    if constexpr (std::is_same_v<Sink, VectorSink>) {
      sink.vec.SetValue(sink.row, std::move(*casted));
    } else {
      sink.out = std::move(*casted);
    }
    return true;
  }
};

[[noreturn]] void ThrowNoShape(int code, std::string_view reason) {
  THROW_SQL_ERROR(ERR_CODE(code), ERR_MSG(reason));
}

struct ShapeText {
  static void Read(std::string_view data, duckdb::string_t& shape,
                   duckdb::StringHeap& heap) {
    std::string error;
    if (!duckdb::Geometry::TryFromString(duckdb::string_t::Unsafe(data), shape,
                                         heap, error)) {
      ThrowNoShape(ERRCODE_INVALID_TEXT_REPRESENTATION, error);
    }
  }
};

struct ShapeBinary {
  static void Read(std::string_view data, duckdb::string_t& shape,
                   duckdb::StringHeap& heap) {
    std::string error;
    if (!duckdb::Geometry::TryFromBinary(duckdb::string_t::Unsafe(data), shape,
                                         heap, duckdb::BrokenShapes::REJECT,
                                         error)) {
      ThrowNoShape(ERRCODE_INVALID_BINARY_REPRESENTATION, error);
    }
  }
};

template<typename Format>
struct AnyShape {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    if (context.srid) {
      context.srid->Add(irs::geo::SridOf(data).value_or(0));
    }
    sink.Geometry([&](duckdb::string_t& shape, duckdb::StringHeap& heap) {
      Format::Read(data, shape, heap);
    });
    return true;
  }
};

template<typename Format>
struct LimitedShape {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    const auto srid = irs::geo::SridOf(data).value_or(0);
    if constexpr (std::is_same_v<Sink, ValueSink>) {
      const auto type = duckdb::GeoType::WithSrid(sink.type, srid);
      ValueSink with_srid{type, sink.out};
      Store(data, srid, with_srid);
    } else {
      Store(data, srid, sink);
    }
    return true;
  }

 private:
  template<typename Sink>
  static void Store(std::string_view data, uint32_t srid, Sink& sink) {
    const auto& type = sink.Type();
    const bool on_globe = type.id() == duckdb::LogicalTypeId::GEOGRAPHY;
    if (on_globe && duckdb::CoordinateReferenceSystem::IsProjected(srid)) {
      ThrowNoShape(ERRCODE_INVALID_PARAMETER_VALUE, irs::geo::kOnlyLonLat);
    }
    sink.Geometry([&](duckdb::string_t& shape, duckdb::StringHeap& heap) {
      Format::Read(data, shape, heap);
      if (std::string error;
          on_globe && !irs::geo::TryOntoGlobe(shape, heap, error)) {
        ThrowNoShape(ERRCODE_INVALID_PARAMETER_VALUE, error);
      }
      if (const auto mismatch = duckdb::MismatchOf(type, srid, shape)) {
        ThrowNoShape(ERRCODE_INVALID_PARAMETER_VALUE, *mismatch);
      }
    });
  }
};

template<RegKind Kind>
struct RegText {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    if (PgText<int64_t>::Decode(context, data, sink)) {
      return true;
    }
    context.failure = {};
    SDB_ASSERT(context.client);
    uint64_t oid = kInvalidOid;
    const auto lookup = [&] {
      oid = *sdb::pg::RegIn(sdb::pg::MakeSession(context.client), Kind, data,
                            nullptr);
    };
    if (sdb::ConnectionContext::Get(*context.client)
          .Session()
          .HasTransaction()) {
      lookup();
    } else {
      sdb::ConnectionContext::Get(*context.client)
        .RunFunctionInTransaction(lookup);
    }
    sink.Fixed(static_cast<int64_t>(oid));
    return true;
  }
};

template<typename DecodeField>
duckdb::idx_t DecodeRows(DeserializeContext& ctx,
                         std::span<const std::string_view> fields,
                         duckdb::Vector& vec, duckdb::idx_t offset,
                         uint64_t* failed, DecodeField&& decode) {
  duckdb::idx_t failures = 0;
  ctx.failure = {};
  for (duckdb::idx_t row = 0; row < fields.size(); ++row) {
    const auto field = fields[row];
    if (!field.data()) {
      duckdb::FlatVector::SetNull(vec, offset + row, true);
      continue;
    }
    VectorSink sink{vec, offset + row};
    if (!TryDecodeInput([&] { return decode(field, sink); },
                        failures == 0 ? &ctx.column_error : nullptr))
      [[unlikely]] {
      if (failures == 0) {
        ctx.column_failure = ctx.failure;
      }
      ctx.failure = {};
      duckdb::FlatVector::SetNull(vec, offset + row, true);
      failed[row / 64] |= uint64_t{1} << (row % 64);
      ++failures;
    }
  }
  return failures;
}

template<typename Core>
duckdb::idx_t DecodeColumn(DeserializeContext& ctx,
                           std::span<const std::string_view> fields,
                           duckdb::Vector& vec, duckdb::idx_t offset,
                           uint64_t* failed) {
  return DecodeRows(ctx, fields, vec, offset, failed,
                    [&](std::string_view field, VectorSink& sink) {
                      return Core::template Decode<VectorSink>(ctx, field,
                                                               sink);
                    });
}

template<typename Core>
bool DecodeElements(DeserializeContext& ctx, std::string_view& data,
                    duckdb::Vector& child, duckdb::idx_t first,
                    duckdb::idx_t count) {
  if constexpr (requires { Core::kElementBytes; }) {
    const auto size = count * Core::kElementBytes;
    auto* out =
      duckdb::FlatVector::GetDataMutable<typename Core::Element>(child);
    if (size <= data.size() &&
        Core::DecodeAll(data.data(), out + first, count)) {
      data.remove_prefix(size);
      return true;
    }
  }
  for (duckdb::idx_t i = 0; i < count; ++i) {
    if (data.size() < sizeof(int32_t)) {
      return false;
    }
    const auto len = absl::big_endian::Load<int32_t>(data.data());
    data.remove_prefix(sizeof(int32_t));
    if (len == -1) {
      duckdb::FlatVector::SetNull(child, first + i, true);
      continue;
    }
    if (len < 0 || static_cast<size_t>(len) > data.size()) {
      return false;
    }
    VectorSink sink{child, first + i};
    if (!Core::template Decode<VectorSink>(ctx, data.substr(0, len), sink)) {
      return false;
    }
    data.remove_prefix(len);
  }
  return true;
}

template<typename Core, typename Sink>
DeserializationFunction<Sink> DecoderFor() {
  if constexpr (std::is_same_v<Sink, ColumnSink>) {
    return &DecodeColumn<Core>;
  } else if constexpr (std::is_same_v<Sink, ElementsSink>) {
    return &DecodeElements<Core>;
  } else {
    return &Core::template Decode<Sink>;
  }
}

template<typename Sink>
DeserializationFunction<Sink> RegTextDecoder(RegKind kind) {
  return irs::Resolve(kind, [&]<RegKind K> -> DeserializationFunction<Sink> {
    return DecoderFor<RegText<K>, Sink>();
  });
}

struct BignumBin {
  template<typename Sink>
  static bool Decode(DeserializeContext& context, std::string_view data,
                     Sink& sink) {
    PgNumeric numeric;
    if (!ReadPgNumeric(data, numeric)) {
      return false;
    }
    if (!IsFinite(numeric)) {
      ThrowIntegerCastError(numeric, duckdb::LogicalTypeId::BIGNUM);
    }
    return DefaultText::Decode(context, PgNumericText(numeric), sink);
  }
};

struct DefaultBin {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view, Sink&) {
    return false;
  }
};

// Pick the binary or text core by wire format -- the twin of serialize's
// SelectFieldSerializer.
template<typename BinCore, typename TextCore, typename Sink>
DeserializationFunction<Sink> SelectDecoder(bool binary) {
  if constexpr (std::is_same_v<Sink, ElementsSink>) {
    SDB_ASSERT(binary);
    return DecoderFor<BinCore, Sink>();
  } else {
    return binary ? DecoderFor<BinCore, Sink>() : DecoderFor<TextCore, Sink>();
  }
}

// ===========================================================================
// Nested decoding (list / struct / map)
// ===========================================================================
//
// The leaf cores above land each scalar field; the machinery below rebuilds the
// PG array/composite wire forms into the column's Vector children, resolving
// the child decoders through GetDeserialization (the deserialize twin of how
// serialize walks to the leaf core). The thin nested cores at the end wrap this
// so the GetDeserialization switch dispatches LIST/STRUCT/MAP the same way as
// the scalars.

template<typename T>
T* Out(duckdb::Vector& vec) {
  return duckdb::FlatVector::GetDataMutable<T>(vec);
}

// Decode one element body into the list's child vector at `index`, recursing on
// the child type's decoder; -1 length (binary) or is_null (text) -> NULL slot.
// Nested decoding always targets a Vector child, so it routes through the
// VectorSink decoders.
bool DecodeChild(DeserializeContext& ctx, const duckdb::LogicalType& child_type,
                 VarFormat format, std::string_view body, duckdb::Vector& child,
                 duckdb::idx_t index) {
  const auto fn = GetDeserialization<VectorSink>(child_type, format);
  if (fn == nullptr) {
    return false;
  }
  VectorSink sink{child, index};
  const bool whole_fields = std::exchange(ctx.string_t_fields, false);
  absl::Cleanup restore = [&] { ctx.string_t_fields = whole_fields; };
  return fn(ctx, body, sink);
}

// Resolve (and cache, per type+format) the field deserializers of a record-like
// type -- the deserialize twin of serialize's GetSerializersCache. Built once
// on the first decode of the type, then reused for every row/element instead of
// re-resolving per field. STRUCT uses its field types; MAP its key/value.
const std::vector<DeserializationFunction<VectorSink>>& GetRecordFieldDecoders(
  DeserializeContext& ctx, const duckdb::LogicalType& type, VarFormat format) {
  if (ctx.record_cache == nullptr) {
    ctx.record_cache = std::make_unique<RecordDeserializers>();
  }
  const auto key = reinterpret_cast<uintptr_t>(&type.GetTypeInfo()) |
                   static_cast<uintptr_t>(format == VarFormat::Binary ? 1 : 0);
  auto [it, inserted] = ctx.record_cache->fields.try_emplace(key);
  auto& fns = it->second;
  if (inserted) {
    if (type.id() == duckdb::LogicalTypeId::MAP) {
      fns.push_back(
        GetDeserialization<VectorSink>(duckdb::MapType::KeyType(type), format));
      fns.push_back(GetDeserialization<VectorSink>(
        duckdb::MapType::ValueType(type), format));
    } else {
      const auto& children = duckdb::StructType::GetChildTypes(type);
      fns.reserve(children.size());
      for (const auto& [name, child_type] : children) {
        (void)name;
        fns.push_back(GetDeserialization<VectorSink>(child_type, format));
      }
    }
  }
  return fns;
}

class ElementSlots {
 public:
  ElementSlots(duckdb::Vector& vec, duckdb::idx_t row)
    : _vec{vec},
      _row{row},
      _fixed{vec.GetType().id() == duckdb::LogicalTypeId::ARRAY},
      _child{_fixed ? duckdb::ArrayVector::GetChildMutable(vec)
                    : duckdb::ListVector::GetChildMutable(vec)} {
    if (_fixed) {
      const auto size = duckdb::ArrayType::GetSize(vec.GetType());
      _first = row * size;
      _capacity = _first + size;
    } else {
      _first = duckdb::ListVector::GetListSize(vec);
      _capacity = duckdb::ListVector::GetListCapacity(vec);
    }
    _end = _first;
  }
  ~ElementSlots() {
    if (!_fixed) {
      duckdb::ListVector::SetListSize(_vec, _end);
    }
  }
  ElementSlots(const ElementSlots&) = delete;
  ElementSlots& operator=(const ElementSlots&) = delete;

  bool Add(duckdb::idx_t count) {
    if (_end + count > _capacity) [[unlikely]] {
      if (_fixed) {
        return false;
      }
      duckdb::ListVector::Reserve(_vec, _end + count);
      _capacity = duckdb::ListVector::GetListCapacity(_vec);
    }
    _end += count;
    return true;
  }

  bool Finish() {
    if (_fixed) {
      return _end == _capacity;
    }
    Out<duckdb::list_entry_t>(_vec)[_row] = {_first, _end - _first};
    return true;
  }

  duckdb::Vector& Child() const { return _child; }
  duckdb::idx_t First() const { return _first; }
  duckdb::idx_t Last() const { return _end - 1; }

 private:
  duckdb::Vector& _vec;
  duckdb::idx_t _row;
  bool _fixed;
  duckdb::Vector& _child;
  duckdb::idx_t _first;
  duckdb::idx_t _end;
  duckdb::idx_t _capacity;
};

constexpr size_t kArrayHeaderBytes = 12;
constexpr size_t kArrayDimBytes = 8;
constexpr std::string_view kEmptyArrayDim{"\0\0\0\0\0\0\0\0", kArrayDimBytes};

duckdb::idx_t BinaryArrayDim(std::string_view dims) {
  return absl::big_endian::Load<uint32_t>(dims.data());
}

// Reconstruct one LIST dimension of a PG multidimensional array into `vec` at
// `row`. The serializer (FlattenArray) emits a single row-major leaf stream:
// `dims` describe the remaining nesting, so a list of the first one's size is
// written, whose children are either deeper sub-lists or the leaf elements read
// from the stream. `data` advances through the leaf stream. The DuckDB column
// type mirrors the dimension count.
bool DecodeBinaryDim(DeserializeContext& ctx, std::string_view dims,
                     std::string_view& data,
                     DeserializationFunction<ElementsSink> decode,
                     duckdb::Vector& vec, duckdb::idx_t row) {
  const auto count = BinaryArrayDim(dims);
  ElementSlots slots{vec, row};
  if (!slots.Add(count)) {
    return false;
  }
  dims.remove_prefix(kArrayDimBytes);
  if (dims.empty()) {
    if (count != 0 && !decode(ctx, data, slots.Child(), slots.First(), count)) {
      return false;
    }
  } else {
    for (duckdb::idx_t i = 0; i < count; ++i) {
      if (!DecodeBinaryDim(ctx, dims, data, decode, slots.Child(),
                           slots.First() + i)) {
        return false;
      }
    }
  }
  return slots.Finish();
}

struct ArrayElementDecoder {
  size_t ndim;
  DeserializationFunction<ElementsSink> decode;
};

ArrayElementDecoder ElementDecoderOf(
  const duckdb::LogicalType& type,
  size_t max_ndim = std::numeric_limits<size_t>::max()) {
  const auto* element = &duckdb::ListOrArrayChildType(type);
  size_t ndim = 1;
  for (; ndim < max_ndim && IsArrayDimension(*element); ++ndim) {
    element = &duckdb::ListOrArrayChildType(*element);
  }
  return {ndim, GetDeserialization<ElementsSink>(*element, VarFormat::Binary)};
}

// PG array binary: int32 ndim, int32 flags, int32 elem_oid, then
// ndim x (int32 size, int32 lower_bound), then the flattened leaf stream of
// int32 len (-1 = NULL) + bytes. The column type is authoritative and the
// dimensions drive the multi-dim rebuild. Each LIST/MAP level is one wire
// dimension (MAP is physically a LIST of key/value structs, ARRAY has a fixed
// size); the serialize side rejects ragged nestings, so a well-formed array is
// always rectangular here.
bool DecodeBinaryArray(DeserializeContext& ctx, std::string_view data,
                       duckdb::Vector& vec, duckdb::idx_t row,
                       ArrayElementDecoder elements) {
  if (data.size() < kArrayHeaderBytes) {
    return false;
  }
  const size_t ndim = absl::big_endian::Load<uint32_t>(data.data());
  auto rest = data.substr(kArrayHeaderBytes);
  if (ndim > rest.size() / kArrayDimBytes) {
    return false;
  }
  auto dims = rest.substr(0, ndim * kArrayDimBytes);
  rest.remove_prefix(dims.size());
  constexpr uint64_t kMaxCount = uint64_t{1} << 32;
  uint64_t count = ndim != 0;
  uint64_t entries = 0;
  for (size_t at = 0; at < dims.size(); at += kArrayDimBytes) {
    const auto size = BinaryArrayDim(dims.substr(at));
    if (size > std::numeric_limits<int32_t>::max()) {
      return false;
    }
    count = std::min(count * size, kMaxCount);
    entries += count;
  }
  if (ndim < elements.ndim && ndim != 0) {
    elements = ElementDecoderOf(vec.GetType(), ndim);
  }
  if (ndim != elements.ndim) {
    if (count != 0) {
      return false;
    }
    dims = kEmptyArrayDim;
  } else if (count == 0 ? entries > data.size()
                        : count > rest.size() / sizeof(int32_t)) {
    return false;
  }
  return DecodeBinaryDim(ctx, dims, rest, elements.decode, vec, row) &&
         (rest.empty() || vec.GetType().id() != duckdb::LogicalTypeId::ARRAY);
}

bool DeserializeBinaryList(DeserializeContext& ctx, std::string_view data,
                           duckdb::Vector& vec, duckdb::idx_t row) {
  return DecodeBinaryArray(ctx, data, vec, row,
                           ElementDecoderOf(vec.GetType()));
}

// PG composite binary: int32 nfields, then per field int32 type_oid,
// int32 len (-1 NULL), len bytes. The column type is authoritative; the wire
// OIDs are ignored. Each field decodes into its own child vector at `row`.
bool DeserializeBinaryStruct(DeserializeContext& ctx, std::string_view data,
                             duckdb::Vector& vec, duckdb::idx_t row) {
  if (data.size() < 4) {
    return false;
  }
  const auto nfields = absl::big_endian::Load<int32_t>(data.data());
  const auto& field_fns =
    GetRecordFieldDecoders(ctx, vec.GetType(), VarFormat::Binary);
  if (nfields < 0 || static_cast<size_t>(nfields) != field_fns.size()) {
    return false;
  }
  auto& entries = duckdb::StructVector::GetEntries(vec);
  size_t offset = 4;
  for (size_t f = 0; f < field_fns.size(); ++f) {
    if (offset + 8 > data.size()) {
      return false;
    }
    offset += 4;  // field type OID (ignored)
    const auto len = absl::big_endian::Load<int32_t>(data.data() + offset);
    offset += 4;
    if (len == -1) {
      duckdb::FlatVector::SetNull(entries[f], row, true);
      continue;
    }
    if (len < 0 || static_cast<size_t>(len) > data.size() - offset) {
      return false;
    }
    VectorSink sink{entries[f], row};
    if (!field_fns[f](ctx, data.substr(offset, len), sink)) {
      return false;
    }
    offset += len;
  }
  return true;
}

// ---- Zero-copy PG text composite decoding ----------------------------------
//
// PG renders nested values as `{a,b}` arrays and `(a,b)` records, recursively
// quoting any element/field that holds a delimiter, bracket, quote, space, the
// word NULL (arrays) or is empty. The two dialects diverge: arrays escape an
// embedded quote as `\"` only and treat a bare case-insensitive `NULL` as SQL
// NULL; records escape it as `""` (and also accept `\"`), treat an *empty*
// field as SQL NULL, and never trim whitespace. The scanners split on top-level
// commas in a single pass without allocating; the resolvers unescape into a
// caller-owned scratch buffer only when an escape is actually present and
// otherwise hand back a view straight into the input.

// Strip surrounding whitespace and one matching `open`/`close` bracket pair.
// Returns false (leaving `s` untouched) when the wrapper is absent.
bool StripWrap(std::string_view& s, char open, char close) {
  while (!s.empty() && absl::ascii_isspace(s.front())) {
    s.remove_prefix(1);
  }
  while (!s.empty() && absl::ascii_isspace(s.back())) {
    s.remove_suffix(1);
  }
  if (s.size() < 2 || s.front() != open || s.back() != close) {
    return false;
  }
  s.remove_prefix(1);
  s.remove_suffix(1);
  return true;
}

const duckdb::LogicalType& ArrayElement(const duckdb::LogicalType& type) {
  const auto* leaf = &type;
  while (IsArrayDimension(*leaf)) {
    leaf = &duckdb::ListOrArrayChildType(*leaf);
  }
  return *leaf;
}

std::string_view Unbackslash(std::string_view text, std::string& scratch) {
  scratch.resize_and_overwrite(text.size(), [&](char* out, size_t) {
    const char* end = duckdb::RewriteSpecials(
      out, text, duckdb::MatchAny('\\'),
      [&](char*& cursor, duckdb::idx_t at) -> duckdb::idx_t {
        if (at + 1 < text.size()) {
          *cursor++ = text[at + 1];
          return at + 2;
        }
        *cursor++ = '\\';
        return at + 1;
      });
    return static_cast<size_t>(end - out);
  });
  return scratch;
}

bool IsNullElement(std::string_view raw) {
  return absl::EqualsIgnoreCase(raw, "NULL");
}

// Resolve a non-group array leaf to its value, viewing into `raw` when no
// unescaping is needed and into `scratch` otherwise. `is_null` is set for a
// bare, unescaped, case-insensitive NULL.
std::string_view ResolveArrayLeaf(std::string_view raw, std::string& scratch,
                                  bool& is_null) {
  is_null = false;
  if (!raw.empty() && raw.front() == '"') {
    const std::string_view inner = raw.substr(1, raw.size() - 2);
    if (inner.find('\\') == std::string_view::npos) {
      return inner;
    }
    return Unbackslash(inner, scratch);
  }
  if (raw.find('\\') == std::string_view::npos) {
    is_null = IsNullElement(raw);
    return raw;
  }
  return Unbackslash(raw, scratch);
}

// Scan a record body (inside `()`), calling emit(raw) per top-level field
// (verbatim bytes incl. any quotes; whitespace is part of the value). Double
// quotes use `""` and `\` escapes. An empty body is a zero-field record.
// Returns false on malformed quoting.
template<typename Emit>
bool ScanRecordFields(std::string_view body, Emit&& emit) {
  if (body.empty()) {
    return true;
  }
  const auto plain = duckdb::MatchAny('"', ',', '\\');
  const auto quoted = duckdb::MatchAny('"', '\\');
  size_t i = 0;
  const size_t n = body.size();
  while (true) {
    const size_t start = i;
    while (true) {
      i = duckdb::FindSpecial(body, i, plain);
      if (i >= n || body[i] == ',') {
        break;
      }
      if (body[i] == '\\') {
        i += i + 1 < n ? 2 : 1;
        continue;
      }
      ++i;
      while (true) {
        i = duckdb::FindSpecial(body, i, quoted);
        if (i >= n) {
          return false;
        }
        if (body[i] == '\\') {
          i += i + 1 < n ? 2 : 1;
        } else if (i + 1 < n && body[i + 1] == '"') {
          i += 2;
        } else {
          ++i;
          break;
        }
      }
    }
    emit(body.substr(start, i - start));
    if (i >= n) {
      return true;
    }
    ++i;  // skip comma
    if (i == n) {
      emit(std::string_view{});  // empty field after a trailing comma
      return true;
    }
  }
}

// Resolve one record field, viewing into `raw` when no unescaping is needed and
// into `scratch` otherwise. An empty unquoted field is SQL NULL.
std::string_view ResolveRecordField(std::string_view raw, std::string& scratch,
                                    bool& is_null) {
  is_null = false;
  if (raw.find('"') == std::string_view::npos &&
      raw.find('\\') == std::string_view::npos) {
    is_null = raw.empty();
    return raw;
  }
  bool in_quote = false;
  scratch.resize_and_overwrite(raw.size(), [&](char* out, size_t) {
    const char* end = duckdb::RewriteSpecials(
      out, raw, duckdb::MatchAny('"', '\\'),
      [&](char*& cursor, duckdb::idx_t at) -> duckdb::idx_t {
        const bool has_next = at + 1 < raw.size();
        if (raw[at] == '\\') {
          *cursor++ = has_next ? raw[at + 1] : '\\';
          return has_next ? at + 2 : at + 1;
        }
        if (in_quote && has_next && raw[at + 1] == '"') {
          *cursor++ = '"';
          return at + 2;
        }
        in_quote = !in_quote;
        return at + 1;
      });
    return static_cast<size_t>(end - out);
  });
  return scratch;
}

// Decode a record body (inside `()`) into its fields, writing field f into
// dst(f) at `index`. Shared by STRUCT and the STRUCT(key,value) of a MAP entry.
// Returns false on a field-count mismatch or a child failure.
template<typename DstFn>
bool DecodeRecordFields(
  DeserializeContext& ctx, std::string_view body,
  std::span<const DeserializationFunction<VectorSink>> field_fns, DstFn&& dst,
  std::string& scratch, duckdb::idx_t index) {
  if (body.empty()) {
    // PG renders a single NULL-field record as `()`; for a 1-column record that
    // empty body is one NULL field (not zero), so it round-trips. A 0-column
    // record stays empty; anything wider is too few columns.
    if (field_fns.size() == 1) {
      duckdb::FlatVector::SetNull(dst(0), index, true);
      return true;
    }
    return field_fns.empty();
  }
  size_t f = 0;
  bool ok = true;
  if (!ScanRecordFields(body, [&](std::string_view raw) {
        if (!ok) {
          return;
        }
        if (f >= field_fns.size()) {
          ok = false;
          return;
        }
        bool is_null = false;
        const std::string_view val = ResolveRecordField(raw, scratch, is_null);
        duckdb::Vector& d = dst(f);
        if (is_null) {
          duckdb::FlatVector::SetNull(d, index, true);
        } else {
          VectorSink sink{d, index};
          if (!field_fns[f](ctx, val, sink)) {
            ok = false;
            return;
          }
        }
        ++f;
      })) {
    return false;
  }
  return ok && f == field_fns.size();
}

class TextArrayDecoder {
 public:
  TextArrayDecoder(DeserializeContext& ctx, const duckdb::LogicalType& type)
    : _ctx{ctx}, _delim{ArrayDelimiter(ArrayElement(type))} {
    const auto* element = &duckdb::ListOrArrayChildType(type);
    for (; element->id() == duckdb::LogicalTypeId::LIST &&
           IsArrayDimension(*element);
         element = &duckdb::ListOrArrayChildType(*element)) {
      ++_inner_lists;
    }
    _element_is_array = IsArrayDimension(*element);
    _decode = GetDeserialization<VectorSink>(*element, VarFormat::Text);
  }

  bool operator()(std::string_view text, VectorSink& sink) const {
    return Decode(text, sink, _inner_lists);
  }

 private:
  bool Decode(std::string_view text, VectorSink& sink,
              size_t inner_lists) const {
    if (!StripWrap(text, '{', '}')) {
      return false;
    }
    ElementSlots slots{sink.vec, sink.row};
    const bool nested = inner_lists != 0 || _element_is_array;
    return duckdb::SplitPostgresArray(
             text, _delim,
             [&](std::string_view element, bool group) {
               if (!slots.Add(1)) {
                 return false;
               }
               bool is_null = false;
               if (!nested || !group) {
                 element = ResolveArrayLeaf(element, _scratch, is_null);
               }
               VectorSink slot{slots.Child(), slots.Last()};
               if (is_null) {
                 duckdb::FlatVector::SetNull(slot.vec, slot.row, true);
                 return true;
               }
               return inner_lists == 0
                        ? _decode(_ctx, element, slot)
                        : group && Decode(element, slot, inner_lists - 1);
             }) &&
           slots.Finish();
  }

  DeserializeContext& _ctx;
  char _delim;
  size_t _inner_lists = 0;
  bool _element_is_array;
  DeserializationFunction<VectorSink> _decode;
  mutable std::string _scratch;
};

bool DeserializeTextList(DeserializeContext& ctx, std::string_view data,
                         duckdb::Vector& vec, duckdb::idx_t row) {
  VectorSink sink{vec, row};
  return TextArrayDecoder{ctx, vec.GetType()}(data, sink);
}

bool DeserializeTextStruct(DeserializeContext& ctx, std::string_view data,
                           duckdb::Vector& vec, duckdb::idx_t row) {
  std::string_view body = data;
  if (!StripWrap(body, '(', ')')) {
    return false;
  }
  const auto& field_fns =
    GetRecordFieldDecoders(ctx, vec.GetType(), VarFormat::Text);
  auto& entries = duckdb::StructVector::GetEntries(vec);
  std::string scratch;
  return DecodeRecordFields(
    ctx, body, field_fns,
    [&](size_t f) -> duckdb::Vector& { return entries[f]; }, scratch, row);
}

template<typename Decode>
bool DecodeElements(duckdb::Vector& vec, duckdb::idx_t row, duckdb::idx_t count,
                    Decode&& decode) {
  ElementSlots slots{vec, row};
  if (!slots.Add(count)) {
    return false;
  }
  for (duckdb::idx_t i = 0; i < count; ++i) {
    if (!decode(slots.Child(), slots.First() + i)) {
      return false;
    }
  }
  return slots.Finish();
}

bool DeserializeBinaryMap(DeserializeContext& ctx, std::string_view data,
                          duckdb::Vector& vec, duckdb::idx_t row) {
  if (data.size() < 12) {
    return false;
  }
  const auto ndims = absl::big_endian::Load<int32_t>(data.data());
  const auto& field_fns =
    GetRecordFieldDecoders(ctx, vec.GetType(), VarFormat::Binary);
  if (ndims == 0) {
    return ElementSlots{vec, row}.Finish();
  }
  if (ndims != 1 || data.size() < 12 + 8) {
    return false;
  }
  const auto count = absl::big_endian::Load<int32_t>(data.data() + 12);
  size_t offset = 12 + 8;
  constexpr size_t kMinEntrySize = 4 + 4 + 2 * 8;
  if (count < 0 ||
      static_cast<size_t>(count) > (data.size() - offset) / kMinEntrySize) {
    return false;
  }
  return DecodeElements(
    vec, row, static_cast<duckdb::idx_t>(count),
    [&](duckdb::Vector& child, duckdb::idx_t index) {
      // Each entry is a non-null STRUCT(key,value) on the wire: int32 elem len
      // then the binary record body { int32 nfields, per field oid+len+bytes }.
      if (offset + 4 > data.size()) {
        return false;
      }
      const auto elem_len =
        absl::big_endian::Load<int32_t>(data.data() + offset);
      offset += 4;
      if (elem_len < 4 ||
          static_cast<size_t>(elem_len) > data.size() - offset) {
        return false;
      }
      const auto entry = data.substr(offset, elem_len);
      offset += elem_len;
      if (absl::big_endian::Load<int32_t>(entry.data()) != 2) {
        return false;
      }
      size_t fo = 4;
      auto field = [&](DeserializationFunction<VectorSink> fn,
                       duckdb::Vector& dst) {
        if (fo + 8 > entry.size()) {
          return false;
        }
        fo += 4;  // field OID (ignored)
        const auto len = absl::big_endian::Load<int32_t>(entry.data() + fo);
        fo += 4;
        if (len == -1) {
          duckdb::FlatVector::SetNull(dst, index, true);
          return true;
        }
        if (len < 0 || static_cast<size_t>(len) > entry.size() - fo) {
          return false;
        }
        VectorSink sink{dst, index};
        if (!fn(ctx, entry.substr(fo, len), sink)) {
          return false;
        }
        fo += len;
        return true;
      };
      auto& entries = duckdb::StructVector::GetEntries(child);
      return field(field_fns[0], entries[0]) && field(field_fns[1], entries[1]);
    });
}

bool DeserializeTextMap(DeserializeContext& ctx, std::string_view data,
                        duckdb::Vector& vec, duckdb::idx_t row) {
  // A MAP serializes exactly like LIST(STRUCT(key,value)): `{"(k,v)",...}`.
  // Each array element is a quoted record, so it decodes through the array
  // scanner (to unquote the entry) and the record decoder (key + value).
  std::string_view body = data;
  if (!StripWrap(body, '{', '}')) {
    return false;
  }
  const auto& field_fns =
    GetRecordFieldDecoders(ctx, vec.GetType(), VarFormat::Text);
  ElementSlots slots{vec, row};
  auto& entries = duckdb::StructVector::GetEntries(slots.Child());
  std::string entry_scratch;
  std::string field_scratch;
  return duckdb::SplitPostgresArray(
           body, ',',
           [&](std::string_view entry, bool) {
             bool is_null = false;
             entry = ResolveArrayLeaf(entry, entry_scratch, is_null);
             return !is_null && StripWrap(entry, '(', ')') && slots.Add(1) &&
                    DecodeRecordFields(
                      ctx, entry, field_fns,
                      [&](size_t f) -> duckdb::Vector& { return entries[f]; },
                      field_scratch, slots.Last());
           }) &&
         slots.Finish();
}

// The nested decoders rebuild into a Vector child structure. ValueSink decodes
// into a one-row scratch Vector through that same machinery, then lifts the
// Value out.
using NestedVectorFn = bool (*)(DeserializeContext&, std::string_view,
                                duckdb::Vector&, duckdb::idx_t);

template<typename T>
bool DecodeNumberArrayValue(std::string_view data, ValueSink& sink,
                            const duckdb::LogicalType& child_type, bool array) {
  if (data.size() < 20) {
    return false;
  }
  const auto ndim = absl::big_endian::Load<int32_t>(data.data());
  const auto count = absl::big_endian::Load<int32_t>(data.data() + 12);
  constexpr size_t kStride = sizeof(int32_t) + sizeof(T);
  if (ndim != 1 || count < 0 ||
      (array && static_cast<duckdb::idx_t>(count) !=
                  duckdb::ArrayType::GetSize(sink.type)) ||
      data.size() != 20 + static_cast<size_t>(count) * kStride) {
    return false;
  }
  std::vector<duckdb::Value> values;
  values.reserve(static_cast<size_t>(count));
  const char* p = data.data() + 20;
  for (int32_t i = 0; i < count; ++i, p += kStride) {
    if (absl::big_endian::Load<int32_t>(p) != sizeof(T)) {
      return false;
    }
    values.push_back(duckdb::Value::CreateValue(
      absl::big_endian::Load<T>(p + sizeof(int32_t))));
  }
  sink.out = array ? duckdb::Value::ARRAY(child_type, std::move(values))
                   : duckdb::Value::LIST(child_type, std::move(values));
  return true;
}

bool DecodeNumberArrayValue(std::string_view data, ValueSink& sink) {
  const bool array = sink.type.id() == duckdb::LogicalTypeId::ARRAY;
  if (!array && sink.type.id() != duckdb::LogicalTypeId::LIST) {
    return false;
  }
  const auto& child_type = array ? duckdb::ArrayType::GetChildType(sink.type)
                                 : duckdb::ListType::GetChildType(sink.type);
  switch (child_type.id()) {
    case duckdb::LogicalTypeId::FLOAT:
      return DecodeNumberArrayValue<float>(data, sink, child_type, array);
    case duckdb::LogicalTypeId::DOUBLE:
      return DecodeNumberArrayValue<double>(data, sink, child_type, array);
    default:
      return false;
  }
}

template<typename Sink>
struct NestedAdapter;

template<>
struct NestedAdapter<VectorSink> {
  template<NestedVectorFn Fn>
  static bool Run(DeserializeContext& ctx, std::string_view data,
                  VectorSink& sink) {
    return Fn(ctx, data, sink.vec, sink.row);
  }
};

template<>
struct NestedAdapter<ValueSink> {
  template<NestedVectorFn Fn>
  static bool Run(DeserializeContext& ctx, std::string_view data,
                  ValueSink& sink) {
    if constexpr (Fn == &DeserializeBinaryList) {
      if (DecodeNumberArrayValue(data, sink)) {
        return true;
      }
    }
    const auto& element = duckdb::InnermostType(sink.type);
    duckdb::SridOfShapes srid;
    ctx.srid = duckdb::GeoType::IsGeo(element) ? &srid : nullptr;
    const absl::Cleanup restore = [&] { ctx.srid = nullptr; };
    duckdb::Vector scratch{sink.type, 1};
    if (!Fn(ctx, data, scratch, 0)) {
      return false;
    }
    sink.out = scratch.GetValue(0);
    if (srid.Get() != 0) {
      sink.out = sink.out.DefaultCastAs(duckdb::WithInnermostType(
        sink.type, duckdb::GeoType::WithSrid(element, srid.Get())));
    }
    return true;
  }
};

// STRUCT vector entries: [0]=ip_type (1=IPv4, 2=IPv6), [1]=address (signed
// hugeint, IPv6 top bit flipped for sort order), [2]=mask. Inverse of ReadInet.
void StoreInet(duckdb::Vector& vec, duckdb::idx_t row, INET_IPAddressType type,
               uint64_t addr_hi, uint64_t addr_lo, uint16_t mask) {
  if (type == INET_IP_ADDRESS_V6) {
    addr_hi ^= kInetV6SortBit;
  }
  auto& entries = duckdb::StructVector::GetEntries(vec);
  Out<uint8_t>(entries[kInetIpTypeChild])[row] = static_cast<uint8_t>(type);
  duckdb::hugeint_t stored;
  stored.lower = addr_lo;
  stored.upper = static_cast<int64_t>(addr_hi);
  Out<duckdb::hugeint_t>(entries[kInetAddressChild])[row] = stored;
  Out<uint16_t>(entries[kInetMaskChild])[row] = mask;
}

void StoreCtid(duckdb::Vector& vec, duckdb::idx_t row, int64_t tid) {
  auto& entries = duckdb::StructVector::GetEntries(vec);
  duckdb::FlatVector::GetDataMutable<uint32_t>(entries[0])[row] =
    static_cast<uint32_t>(tid >> 16);
  duckdb::FlatVector::GetDataMutable<uint16_t>(entries[1])[row] =
    static_cast<uint16_t>(tid);
}

bool DeserializeBinaryCtid(DeserializeContext&, std::string_view data,
                           duckdb::Vector& vec, duckdb::idx_t row) {
  const auto tid = TidRecv(data);
  if (!tid) {
    return false;
  }
  StoreCtid(vec, row, *tid);
  return true;
}

bool DeserializeTextCtid(DeserializeContext&, std::string_view data,
                         duckdb::Vector& vec, duckdb::idx_t row) {
  int64_t tid = 0;
  if (TryParseTid(data, tid)) {
    return false;
  }
  StoreCtid(vec, row, tid);
  return true;
}

template<bool Cidr>
bool DeserializeBinaryInet(DeserializeContext&, std::string_view data,
                           duckdb::Vector& vec, duckdb::idx_t row) {
  InetWireHeader header;
  if (data.size() < sizeof(header)) {
    return false;
  }
  std::memcpy(&header, data.data(), sizeof(header));
  const bool is_v6 = header.family == kPgsqlAfInet6;
  const bool known_family = is_v6 || header.family == kPgsqlAfInet;
  const uint32_t address_size = is_v6 ? kInetWireV6Size : kInetWireV4Size;
  const bool size_matches_family = header.size == address_size;
  const bool mask_fits_address = header.bits <= address_size * CHAR_BIT;
  const bool length_is_exact = data.size() == sizeof(header) + address_size;
  if (!known_family || !size_matches_family || !mask_fits_address ||
      !length_is_exact) {
    return false;
  }
  const char* addr = data.data() + sizeof(header);
  INET_IPAddress inet;
  inet.mask = header.bits;
  if (is_v6) {
    inet.type = INET_IP_ADDRESS_V6;
    inet.address.upper = absl::big_endian::Load<uint64_t>(addr);
    inet.address.lower =
      absl::big_endian::Load<uint64_t>(addr + sizeof(uint64_t));
  } else {
    inet.type = INET_IP_ADDRESS_V4;
    inet.address.upper = 0;
    inet.address.lower = absl::big_endian::Load<uint32_t>(addr);
  }
  if (Cidr && ipaddress_has_host_bits(&inet)) {
    return false;
  }
  StoreInet(vec, row, inet.type, inet.address.upper, inet.address.lower,
            inet.mask);
  return true;
}

template<bool Cidr>
bool DeserializeTextInet(DeserializeContext&, std::string_view data,
                         duckdb::Vector& vec, duckdb::idx_t row) {
  INET_IPAddress inet;
  try {
    inet = Cidr ? cidr_from_string(data.data(), data.size())
                : ipaddress_from_string(data.data(), data.size());
  } catch (...) {
    return false;
  }
  if (inet.type == INET_IP_ADDRESS_INVALID) {
    return false;
  }
  if (Cidr && ipaddress_has_host_bits(&inet)) {
    return false;
  }
  StoreInet(vec, row, inet.type, inet.address.upper, inet.address.lower,
            inet.mask);
  return true;
}

bool DeserializeTextRange(DeserializeContext& ctx, std::string_view data,
                          duckdb::Vector& vec, duckdb::idx_t row) {
  ParsedRange range;
  if (ParseRange(data, range)) {
    return false;
  }
  auto& children = duckdb::StructVector::GetEntries(vec);
  const auto bound = [&](duckdb::idx_t child, uint8_t infinite,
                         std::string_view text) {
    return (range.flags & (kRangeEmpty | infinite)) ||
           DecodeChild(ctx, children[child].GetType(), VarFormat::Text, text,
                       children[child], row);
  };
  return bound(kRangeLowerChild, kRangeLowerInfinite, range.lower) &&
         bound(kRangeUpperChild, kRangeUpperInfinite, range.upper) &&
         FinishRange(vec, row, range.flags);
}

bool DeserializeBinaryRange(DeserializeContext& ctx, std::string_view data,
                            duckdb::Vector& vec, duckdb::idx_t row) {
  if (data.empty()) {
    return false;
  }
  const auto flags = static_cast<uint8_t>(
    data[0] & (kRangeEmpty | kRangeLowerInclusive | kRangeUpperInclusive |
               kRangeLowerInfinite | kRangeUpperInfinite));
  data.remove_prefix(1);
  auto& children = duckdb::StructVector::GetEntries(vec);
  const auto bound = [&](duckdb::idx_t child, uint8_t infinite) {
    if (flags & (kRangeEmpty | infinite)) {
      return true;
    }
    if (data.size() < 4) {
      return false;
    }
    const auto length = absl::big_endian::Load<int32_t>(data.data());
    data.remove_prefix(4);
    if (length < 0 || static_cast<size_t>(length) > data.size()) {
      return false;
    }
    const auto body = data.substr(0, length);
    data.remove_prefix(length);
    return DecodeChild(ctx, children[child].GetType(), VarFormat::Binary, body,
                       children[child], row);
  };
  return bound(kRangeLowerChild, kRangeLowerInfinite) &&
         bound(kRangeUpperChild, kRangeUpperInfinite) && data.empty() &&
         FinishRange(vec, row, flags);
}

template<typename Decode>
bool DecodeMultirange(duckdb::Vector& vec, duckdb::idx_t row,
                      duckdb::idx_t count, Decode&& decode) {
  if (!DecodeElements(vec, row, count, decode)) {
    return false;
  }
  FinishMultirange(vec, row);
  return true;
}

bool DeserializeTextMultirange(DeserializeContext& ctx, std::string_view data,
                               duckdb::Vector& vec, duckdb::idx_t row) {
  std::vector<std::string_view> ranges;
  if (SplitMultirange(data, ranges)) {
    return false;
  }
  const auto& range = duckdb::ListType::GetChildType(vec.GetType());
  auto text = ranges.begin();
  return DecodeMultirange(
    vec, row, ranges.size(), [&](duckdb::Vector& child, duckdb::idx_t index) {
      return DecodeChild(ctx, range, VarFormat::Text, *text++, child, index);
    });
}

bool DeserializeBinaryMultirange(DeserializeContext& ctx, std::string_view data,
                                 duckdb::Vector& vec, duckdb::idx_t row) {
  if (data.size() < 4) {
    return false;
  }
  const auto count = absl::big_endian::Load<int32_t>(data.data());
  data.remove_prefix(4);
  if (count < 0 || static_cast<size_t>(count) > data.size() / 5) {
    return false;
  }
  const auto& range = duckdb::ListType::GetChildType(vec.GetType());
  return DecodeMultirange(
           vec, row, static_cast<duckdb::idx_t>(count),
           [&](duckdb::Vector& child, duckdb::idx_t index) {
             if (data.size() < 4) {
               return false;
             }
             const auto length = absl::big_endian::Load<int32_t>(data.data());
             data.remove_prefix(4);
             if (length < 0 || static_cast<size_t>(length) > data.size()) {
               return false;
             }
             const auto body = data.substr(0, length);
             data.remove_prefix(length);
             return DecodeChild(ctx, range, VarFormat::Binary, body, child,
                                index);
           }) &&
         data.empty();
}

// Thin nested cores: present the LIST/STRUCT/MAP rebuilders with the same
// Decode interface as the scalar cores, so the GetDeserialization switch
// dispatches them through SelectDecoder uniformly.
template<NestedVectorFn Fn>
struct Nested {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    const bool whole_fields = std::exchange(ctx.string_t_fields, false);
    absl::Cleanup restore = [&] { ctx.string_t_fields = whole_fields; };
    return NestedAdapter<Sink>::template Run<Fn>(ctx, data, sink);
  }
};

struct FixedArrayText {
  template<typename Sink>
  static bool Decode(DeserializeContext& ctx, std::string_view data,
                     Sink& sink) {
    if (Nested<DeserializeTextList>::Decode(ctx, data, sink)) {
      return true;
    }
    const auto failure = std::exchange(ctx.failure, {});
    if (DefaultText::Decode(ctx, data, sink)) {
      return true;
    }
    ctx.failure = failure;
    return false;
  }
};

template<typename DecodeArray>
duckdb::idx_t DecodeArrayColumn(DeserializeContext& ctx,
                                std::span<const std::string_view> fields,
                                duckdb::Vector& vec, duckdb::idx_t offset,
                                uint64_t* failed, const DecodeArray& decode) {
  const bool whole_fields = std::exchange(ctx.string_t_fields, false);
  absl::Cleanup restore = [&] { ctx.string_t_fields = whole_fields; };
  return DecodeRows(ctx, fields, vec, offset, failed, decode);
}

template<>
duckdb::idx_t DecodeColumn<Nested<DeserializeBinaryList>>(
  DeserializeContext& ctx, std::span<const std::string_view> fields,
  duckdb::Vector& vec, duckdb::idx_t offset, uint64_t* failed) {
  const auto elements = ElementDecoderOf(vec.GetType());
  return DecodeArrayColumn(ctx, fields, vec, offset, failed,
                           [&](std::string_view field, VectorSink& sink) {
                             return DecodeBinaryArray(ctx, field, sink.vec,
                                                      sink.row, elements);
                           });
}

template<>
duckdb::idx_t DecodeColumn<Nested<DeserializeTextList>>(
  DeserializeContext& ctx, std::span<const std::string_view> fields,
  duckdb::Vector& vec, duckdb::idx_t offset, uint64_t* failed) {
  return DecodeArrayColumn(ctx, fields, vec, offset, failed,
                           TextArrayDecoder{ctx, vec.GetType()});
}

template<Geometric kKind>
bool DeserializeTextGeometric(DeserializeContext&, std::string_view data,
                              duckdb::Vector& vec, duckdb::idx_t row) {
  return !ParseGeometric(kKind, data, vec, row);
}

template<Geometric kKind>
bool DeserializeBinaryGeometric(DeserializeContext&, std::string_view data,
                                duckdb::Vector& vec, duckdb::idx_t row) {
  return RecvGeometric(kKind, data, vec, row);
}

template<typename T, auto Parse>
bool DeserializeTextVector(DeserializeContext&, std::string_view data,
                           duckdb::Vector& vec, duckdb::idx_t row) {
  std::vector<T> values;
  if (Parse(data, values)) {
    return false;
  }
  ElementSlots slots{vec, row};
  slots.Add(values.size());
  absl::c_copy(values, Out<T>(slots.Child()) + slots.First());
  return slots.Finish();
}

// The wire form of a TSQUERY value is its query text (OID 25 in both
// formats); the struct's tokenizer/boost fields take their defaults.
struct TsqueryCore {
  template<typename Sink>
  static bool Decode(DeserializeContext&, std::string_view data, Sink& sink) {
    sink.Tsquery(data);
    return true;
  }
};

}  // namespace

template<typename Sink>
DeserializationFunction<Sink> GetDeserialization(
  const duckdb::LogicalType& type, VarFormat format) {
  const bool binary = format == VarFormat::Binary;
  switch (type.id()) {
    using enum duckdb::LogicalTypeId;
    case BOOLEAN:
      return SelectDecoder<BoolBin, BoolText, Sink>(binary);
    case TINYINT:
      return SelectDecoder<LoadBin<int8_t, int16_t>, PgText<int8_t>, Sink>(
        binary);
    case SMALLINT:
      return SelectDecoder<LoadBin<int16_t>, PgText<int16_t>, Sink>(binary);
    case INTEGER:
      return SelectDecoder<LoadBin<int32_t>, PgText<int32_t>, Sink>(binary);
    case BIGINT:
      if (IsTid(type)) {
        return SelectDecoder<ReadFixed<&TidRecv>,
                             ParseFixed<int64_t, &TryParseTid>, Sink>(binary);
      }
      if (binary) {
        return IsOidLike(type) ? DecoderFor<LoadBin<int64_t, uint32_t>, Sink>()
                               : DecoderFor<LoadBin<int64_t>, Sink>();
      }
      if (const auto kind = RegKindOf(type)) {
        return RegTextDecoder<Sink>(*kind);
      }
      return DecoderFor<PgText<int64_t>, Sink>();
    case UTINYINT:
      return SelectDecoder<LoadBin<uint8_t, int16_t>, PgText<uint8_t>, Sink>(
        binary);
    case USMALLINT:
      return SelectDecoder<LoadBin<uint16_t, int32_t>, PgText<uint16_t>, Sink>(
        binary);
    case UINTEGER:
      return SelectDecoder<LoadBin<uint32_t, int64_t>, PgText<uint32_t>, Sink>(
        binary);
    case UBIGINT:
      if (IsXid8(type)) {
        return SelectDecoder<LoadBin<uint64_t>, PgText<uint64_t>, Sink>(binary);
      }
      if (IsPgLsn(type)) {
        return SelectDecoder<LoadBin<uint64_t>, ReadFixed<&ParseLsn>, Sink>(
          binary);
      }
      if (IsMacaddr(type)) {
        return SelectDecoder<ReadFixed<&MacaddrRecv>,
                             ParseFixed<uint64_t, &TryParseMacaddr>, Sink>(
          binary);
      }
      if (IsMacaddr8(type)) {
        return SelectDecoder<ReadFixed<&Macaddr8Recv>,
                             ParseFixed<uint64_t, &TryParseMacaddr8>, Sink>(
          binary);
      }
      return SelectDecoder<UbigintBin, PgText<uint64_t>, Sink>(binary);
    case HUGEINT:
      return SelectDecoder<HugeintBin, PgText<duckdb::hugeint_t>, Sink>(binary);
    case UHUGEINT:
      return SelectDecoder<UhugeintBin, PgText<duckdb::uhugeint_t>, Sink>(
        binary);
    case BIGNUM:
      return SelectDecoder<BignumBin, DefaultText, Sink>(binary);
    case DECIMAL: {
      if (IsMoney(type)) {
        return SelectDecoder<LoadBin<duckdb::hugeint_t, int64_t>, MoneyText,
                             Sink>(binary);
      }
      const auto width = duckdb::DecimalType::GetWidth(type);
      if (width <= duckdb::Decimal::MAX_WIDTH_INT16) {
        return SelectDecoder<DecimalIntBin<int16_t>, DecimalText<int16_t>,
                             Sink>(binary);
      }
      if (width <= duckdb::Decimal::MAX_WIDTH_INT32) {
        return SelectDecoder<DecimalIntBin<int32_t>, DecimalText<int32_t>,
                             Sink>(binary);
      }
      if (width <= duckdb::Decimal::MAX_WIDTH_INT64) {
        return SelectDecoder<DecimalIntBin<int64_t>, DecimalText<int64_t>,
                             Sink>(binary);
      }
      return SelectDecoder<DecimalHugeintBin, DecimalText<duckdb::hugeint_t>,
                           Sink>(binary);
    }
    case FLOAT:
      return SelectDecoder<LoadBin<float>, PgText<float>, Sink>(binary);
    case DOUBLE:
      return SelectDecoder<LoadBin<double>, PgText<double>, Sink>(binary);
    case VARCHAR:
    case CHAR:
      if (IsChar(type)) {
        return SelectDecoder<CharBin, CharText, Sink>(binary);
      }
      if (IsXml(type)) {
        return SelectDecoder<ValidTextBin<XmlIn>, XmlIn, Sink>(binary);
      }
      if (type.IsJSONType()) {
        return SelectDecoder<ValidTextBin<JsonBin>, JsonText, Sink>(binary);
      }
      return SelectDecoder<ValidTextBin<VarcharBin>, VarcharText, Sink>(binary);
    case BLOB:
      return SelectDecoder<BlobBin, BlobText, Sink>(binary);
    case DATE:
      return SelectDecoder<DateBin, PgText<duckdb::date_t>, Sink>(binary);
    case TIME:
      return SelectDecoder<TimeBin, PgText<duckdb::dtime_t>, Sink>(binary);
    case TIME_NS:
      return SelectDecoder<TimeNsBin, PgText<duckdb::dtime_ns_t>, Sink>(binary);
    case TIME_TZ:
      return SelectDecoder<TimeTzBin, TimeTzText, Sink>(binary);
    case TIMESTAMP:
      return SelectDecoder<TimestampBin, PgText<duckdb::timestamp_t>, Sink>(
        binary);
    case TIMESTAMP_SEC:
      return SelectDecoder<TimestampSecBin, PgText<duckdb::timestamp_sec_t>,
                           Sink>(binary);
    case TIMESTAMP_MS:
      return SelectDecoder<TimestampMsBin, PgText<duckdb::timestamp_ms_t>,
                           Sink>(binary);
    case TIMESTAMP_NS:
      return SelectDecoder<TimestampNsBin, PgText<duckdb::timestamp_ns_t>,
                           Sink>(binary);
    case TIMESTAMP_TZ:
      return SelectDecoder<TimestampTzBin, TimestampTzText, Sink>(binary);
    case TIMESTAMP_TZ_NS:
      return SelectDecoder<TimestampTzNsBin, TimestampTzNsText, Sink>(binary);
    case INTERVAL:
      return SelectDecoder<IntervalBin, IntervalText, Sink>(binary);
    case UUID:
      return SelectDecoder<UuidBin, UuidText, Sink>(binary);
    case ENUM:
      return DecoderFor<EnumCore, Sink>();
    case BIT:
      return SelectDecoder<BitBin, BitText, Sink>(binary);
    case LIST:
      if (IsInt2vector(type)) {
        return SelectDecoder<
          Nested<DeserializeBinaryList>,
          Nested<DeserializeTextVector<int16_t, ParseInt2Vector>>, Sink>(
          binary);
      }
      if (IsOidvector(type)) {
        return SelectDecoder<
          Nested<DeserializeBinaryList>,
          Nested<DeserializeTextVector<int64_t, ParseOidVector>>, Sink>(binary);
      }
      if (IsMultirange(type)) {
        return SelectDecoder<Nested<DeserializeBinaryMultirange>,
                             Nested<DeserializeTextMultirange>, Sink>(binary);
      }
      return SelectDecoder<Nested<DeserializeBinaryList>,
                           Nested<DeserializeTextList>, Sink>(binary);
    case ARRAY:
      return SelectDecoder<Nested<DeserializeBinaryList>, FixedArrayText, Sink>(
        binary);
    case TUPLE:
    case STRUCT:
      if (IsCtid(type)) {
        return SelectDecoder<Nested<DeserializeBinaryCtid>,
                             Nested<DeserializeTextCtid>, Sink>(binary);
      }
      if (IsInet(type)) {
        return SelectDecoder<Nested<DeserializeBinaryInet<false>>,
                             Nested<DeserializeTextInet<false>>, Sink>(binary);
      }
      if (IsCidr(type)) {
        return SelectDecoder<Nested<DeserializeBinaryInet<true>>,
                             Nested<DeserializeTextInet<true>>, Sink>(binary);
      }
      if (IsTsquery(type)) {
        return SelectDecoder<ValidTextBin<TsqueryCore>, TsqueryCore, Sink>(
          binary);
      }
      if (IsRange(type)) {
        return SelectDecoder<Nested<DeserializeBinaryRange>,
                             Nested<DeserializeTextRange>, Sink>(binary);
      }
      if (const auto geometric = GeometricOf(type)) {
        return irs::Resolve(*geometric, [&]<Geometric Kind>() {
          return SelectDecoder<Nested<DeserializeBinaryGeometric<Kind>>,
                               Nested<DeserializeTextGeometric<Kind>>, Sink>(
            binary);
        });
      }
      return SelectDecoder<Nested<DeserializeBinaryStruct>,
                           Nested<DeserializeTextStruct>, Sink>(binary);
    case MAP:
      return SelectDecoder<Nested<DeserializeBinaryMap>,
                           Nested<DeserializeTextMap>, Sink>(binary);
    case GEOMETRY:
    case GEOGRAPHY:
      return std::is_same_v<Sink, ValueSink> || duckdb::LimitsShapes(type)
               ? SelectDecoder<LimitedShape<ShapeBinary>,
                               LimitedShape<ShapeText>, Sink>(binary)
               : SelectDecoder<AnyShape<ShapeBinary>, AnyShape<ShapeText>,
                               Sink>(binary);
    case UNION:
    case VARIANT:
    case TYPE:
    case POINTER:
    case INVALID:
    case SQLNULL:
    case UNKNOWN:
    case ANY:
    case UNBOUND:
    case TEMPLATE:
    case STRING_LITERAL:
    case INTEGER_LITERAL:
    case VALIDITY:
    case TABLE:
    case LAMBDA:
      return SelectDecoder<DefaultBin, DefaultText, Sink>(binary);
  }
}

template DeserializationFunction<VectorSink> GetDeserialization<VectorSink>(
  const duckdb::LogicalType&, VarFormat);
template DeserializationFunction<ValueSink> GetDeserialization<ValueSink>(
  const duckdb::LogicalType&, VarFormat);
template DeserializationFunction<ColumnSink> GetDeserialization<ColumnSink>(
  const duckdb::LogicalType&, VarFormat);

namespace {

struct NumericShape {
  int32_t integral = 0;
  int32_t scale = 0;
  bool decimal = true;
};

void Widen(NumericShape& shape, const NumericShape& element) {
  shape.integral = std::max(shape.integral, element.integral);
  shape.scale = std::max(shape.scale, element.scale);
  shape.decimal = shape.decimal && element.decimal;
}

bool BinaryNumericShape(std::string_view data, NumericShape& shape) {
  PgNumeric value;
  if (!ReadPgNumeric(data, value)) {
    return false;
  }
  if (!IsFinite(value)) {
    shape = {.decimal = false};
    return true;
  }
  shape = {.scale = value.dscale};
  const int32_t weight = value.weight;
  for (int32_t i = 0; i < static_cast<int32_t>(value.digits.size() / 2); ++i) {
    const uint16_t group =
      absl::big_endian::Load16(value.digits.data() + i * 2);
    for (int k = 3; k >= 0; --k) {
      const int32_t exponent = 4 * (weight - i) + k;
      if (exponent < -shape.scale) {
        return true;
      }
      if ((group / kNumericDigitPow10[k]) % 10 != 0) {
        shape.integral = std::max(exponent + 1, 0);
        return true;
      }
    }
  }
  return true;
}

struct NumericText {
  int32_t integer_digits = 0;
  int32_t first_integer = -1;
  int32_t fraction_digits = 0;
  int32_t first_fraction = -1;
  int32_t exponent = 0;
};

struct NumericTextOperation {
  template<typename T, bool Negative>
  static bool HandleDigit(T& state, uint8_t digit) {
    if (digit != 0 && state.first_integer < 0) {
      state.first_integer = state.integer_digits;
    }
    ++state.integer_digits;
    return true;
  }

  template<typename T, bool Negative>
  static bool HandleExponent(T& state, int32_t exponent) {
    state.exponent = exponent;
    return true;
  }

  template<typename T, bool Negative>
  static bool HandleDecimal(T& state, uint8_t digit) {
    if (digit != 0 && state.first_fraction < 0) {
      state.first_fraction = state.fraction_digits;
    }
    ++state.fraction_digits;
    return true;
  }

  template<typename T, bool Negative>
  static bool Finalize(T&) {
    return true;
  }
};

void TextNumericShape(std::string_view data, NumericShape& shape) {
  NumericText text;
  if (!duckdb::TextParse::ScanNumberText<NumericTextOperation>(
        data.data(), data.size(), '.', true, text)) {
    shape = {.decimal = false};
    return;
  }
  shape = {.scale = std::max(text.fraction_digits - text.exponent, 0)};
  if (text.first_integer >= 0) {
    shape.integral =
      std::max(text.integer_digits - text.first_integer + text.exponent, 0);
  } else if (text.first_fraction >= 0) {
    shape.integral = std::max(text.exponent - text.first_fraction, 0);
  }
}

bool BinaryNumericArrayShape(std::string_view data, NumericShape& shape,
                             int32_t& depth) {
  if (data.size() < 12) {
    return false;
  }
  const auto ndim = absl::big_endian::Load<int32_t>(data.data());
  if (ndim < 0 || data.size() < 12 + static_cast<size_t>(ndim) * 8) {
    return false;
  }
  depth = std::max(ndim, 1);
  for (size_t offset = 12 + static_cast<size_t>(ndim) * 8;
       offset < data.size();) {
    if (data.size() - offset < sizeof(int32_t)) {
      return false;
    }
    const auto length = absl::big_endian::Load<int32_t>(data.data() + offset);
    offset += sizeof(int32_t);
    if (length == -1) {
      continue;
    }
    if (length < 0 || static_cast<size_t>(length) > data.size() - offset) {
      return false;
    }
    NumericShape element;
    if (!BinaryNumericShape(data.substr(offset, length), element)) {
      return false;
    }
    Widen(shape, element);
    offset += length;
  }
  return true;
}

bool TextNumericArrayShape(std::string_view data, NumericShape& shape,
                           int32_t& depth) {
  std::string scratch;
  int32_t level = 0;
  duckdb::idx_t begin = 0;
  duckdb::ForEachSpecial(
    data, duckdb::MatchAny('{', '}', ',', '"', '\\'), [&](duckdb::idx_t at) {
      switch (data[at]) {
        case '"':
          return duckdb::SkipArrayQuoted(data, at);
        case '\\':
          return at + 2;
        case '{':
          depth = std::max(depth, ++level);
          break;
        case '}':
          --level;
          [[fallthrough]];
        default: {
          const auto raw =
            absl::StripAsciiWhitespace(data.substr(begin, at - begin));
          bool is_null = raw.empty();
          const auto leaf =
            is_null ? raw : ResolveArrayLeaf(raw, scratch, is_null);
          if (!is_null) {
            NumericShape element;
            TextNumericShape(leaf, element);
            Widen(shape, element);
          }
        }
      }
      begin = at + 1;
      return begin;
    });
  return level == 0 && depth > 0;
}

duckdb::LogicalType ShapeType(const NumericShape& shape,
                              const duckdb::LogicalType& expected) {
  constexpr int32_t kMaxWidth = duckdb::Decimal::MAX_WIDTH_DECIMAL;
  const bool decimal = expected.id() == duckdb::LogicalTypeId::DECIMAL;
  if (shape.decimal && shape.integral > kMaxWidth && shape.scale == 0) {
    return duckdb::LogicalType::BIGNUM;
  }
  if (!shape.decimal || shape.integral > kMaxWidth) {
    return decimal ? expected : duckdb::LogicalType::DECIMAL(kMaxWidth, 0);
  }
  if (decimal &&
      shape.integral <= duckdb::DecimalType::GetWidth(expected) -
                          duckdb::DecimalType::GetScale(expected) &&
      shape.scale <= duckdb::DecimalType::GetScale(expected)) {
    return expected;
  }
  const auto scale = std::min(shape.scale, kMaxWidth - shape.integral);
  return duckdb::LogicalType::DECIMAL(
    static_cast<uint8_t>(std::max(shape.integral + scale, 1)),
    static_cast<uint8_t>(scale));
}

}  // namespace

bool DeclaredNumericType(std::string_view data, VarFormat format, bool array,
                         duckdb::LogicalType& type) {
  const bool binary = format == VarFormat::Binary;
  NumericShape shape;
  if (!array) {
    if (binary) {
      if (!BinaryNumericShape(data, shape)) {
        return false;
      }
    } else {
      TextNumericShape(data, shape);
    }
    type = ShapeType(shape, type);
    return true;
  }
  const auto* element = &type;
  int32_t levels = 0;
  while (element->id() == duckdb::LogicalTypeId::LIST) {
    element = &duckdb::ListType::GetChildType(*element);
    ++levels;
  }
  int32_t depth = 0;
  if (!(binary ? BinaryNumericArrayShape(data, shape, depth)
               : TextNumericArrayShape(data, shape, depth))) {
    return false;
  }
  auto result =
    ShapeType(shape, levels == depth ? *element : duckdb::LogicalType{});
  for (int32_t i = 0; i < depth; ++i) {
    result = duckdb::LogicalType::LIST(result);
  }
  type = std::move(result);
  return true;
}

}  // namespace irs::pg
