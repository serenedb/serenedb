////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "server/formats/values/serialize.hpp"

#include <absl/algorithm/container.h>
#include <absl/base/internal/endian.h>
#include <absl/strings/escaping.h>
#include <absl/strings/strip.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bit.hpp"
#include "iresearch/types/blob.hpp"
#include "iresearch/types/limits.hpp"
#include "iresearch/types/logical_type_info.hpp"
#include "iresearch/types/operator/date_trunc.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/powers_of_ten.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/types/value.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/log/log.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/vector/list.hpp"
#include "server/catalog/pg_catalog/functions/regproc.hpp"
#include "server/catalog/types/logical.hpp"
#include "server/catalog/types/mapping.hpp"
#include "server/function/search/ts_query_codec.hpp"
#include "server/function/types/char.hpp"
#include "server/function/types/geometric.hpp"
#include "server/function/types/inet.hpp"
#include "server/function/types/ip_address.hpp"
#include "server/function/types/mac.hpp"
#include "server/function/types/money.hpp"
#include "server/function/types/pg_lsn.hpp"
#include "server/function/types/range.hpp"
#include "server/function/types/tid.hpp"
#include "server/function/types/xml.hpp"
#include "server/network/pg/wire.hpp"

namespace irs::pg {

class TextNode {
 public:
  virtual ~TextNode() = default;
  virtual duckdb::TextColumn Bind(
    const duckdb::RecursiveUnifiedVectorFormat& data,
    const SerializationContext& context) = 0;
};

namespace {

using RUVF = duckdb::RecursiveUnifiedVectorFormat;

[[noreturn]] void ThrowUnsupportedType(const duckdb::LogicalType& type) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("Type '", type.ToString(), "' is not supported"));
}

inline constexpr uint64_t kDynamicOid = std::numeric_limits<uint64_t>::max();

struct StringBinCore {};
struct XmlBinCore {};

struct CharBinCore {
  using Value = duckdb::string_t;
  static constexpr uint32_t kMaxBytes = 1;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value raw) {
    *dst = CharIn(raw.AsView());
    return 1;
  }
};

template<typename Index>
struct EnumBinCore {};

using duckdb::NumberText;

constexpr uint32_t kNumericHeader = 8;
constexpr uint64_t kNumericBase = 10'000;
constexpr uint64_t kFourNumericDigits = duckdb::kPowersOfTen<uint64_t>[16];

template<typename T>
inline constexpr uint32_t kNumericBinaryMaxBytes =
  kNumericHeader + 2 * ((duckdb::NumericLimits<T>::Digits() + 6) / 4);

IRS_FORCE_INLINE uint8_t* PutNumericHeader(uint8_t* data,
                                           uint32_t decimal_digits,
                                           bool negative, int32_t scale) {
  static constexpr uint16_t kNegative = 0x4000;
  const auto ndigits = static_cast<int32_t>((decimal_digits + 3) / 4);
  const auto weight = ndigits - (scale + 3) / 4 - 1;
  absl::big_endian::Store16(data, static_cast<uint16_t>(ndigits));
  absl::big_endian::Store16(data + 2, static_cast<uint16_t>(weight));
  absl::big_endian::Store16(data + 4, negative ? kNegative : 0);
  absl::big_endian::Store16(data + 6, static_cast<uint16_t>(scale));
  return data + kNumericHeader + 2 * ndigits;
}

IRS_FORCE_INLINE size_t RenderNumericBinary(uint8_t* data, uint64_t magnitude,
                                            bool negative, int32_t scale) {
  const auto extra_digits = static_cast<uint32_t>((4 - scale % 4) % 4);
  const auto decimal_digits =
    magnitude == 0 ? 0 : NumberText::Digits(magnitude) + extra_digits;
  auto* out = PutNumericHeader(data, decimal_digits, negative, scale);
  const auto size = static_cast<size_t>(out - data);
  if (extra_digits != 0 && magnitude != 0) {
    const auto base = duckdb::kPowersOfTen<uint64_t>[4 - extra_digits];
    out -= 2;
    absl::big_endian::Store16(
      out, static_cast<uint16_t>(magnitude % base *
                                 duckdb::kPowersOfTen<uint64_t>[extra_digits]));
    magnitude /= base;
  }
  for (; magnitude != 0; magnitude /= kNumericBase) {
    out -= 2;
    absl::big_endian::Store16(out,
                              static_cast<uint16_t>(magnitude % kNumericBase));
  }
  SDB_ASSERT(out == data + kNumericHeader);
  return size;
}

IRS_FORCE_INLINE size_t RenderNumericBinary(uint8_t* data,
                                            NumberText::Wide magnitude,
                                            bool negative, int32_t scale) {
  if (magnitude.upper == 0) {
    return RenderNumericBinary(data, magnitude.lower, negative, scale);
  }
  const auto extra_digits = static_cast<uint32_t>((4 - scale % 4) % 4);
  auto* out = PutNumericHeader(
    data, NumberText::Digits(magnitude) + extra_digits, negative, scale);
  const auto size = static_cast<size_t>(out - data);
  const auto pieces = NumberText::SplitDecimal(magnitude);
  uint64_t carry = 0;
  for (auto piece : {pieces.low, pieces.middle, pieces.top}) {
    piece = piece * duckdb::kPowersOfTen<uint64_t>[extra_digits] + carry;
    carry = piece / kFourNumericDigits;
    piece %= kFourNumericDigits;
    for (int i = 0; i < 4 && out != data + kNumericHeader; ++i) {
      out -= 2;
      absl::big_endian::Store16(out,
                                static_cast<uint16_t>(piece % kNumericBase));
      piece /= kNumericBase;
    }
  }
  SDB_ASSERT(out == data + kNumericHeader);
  return size;
}

template<typename PhysicalType>
struct DecimalBinCore {
  static constexpr uint32_t kMaxBytes = kNumericBinaryMaxBytes<PhysicalType>;

  struct Bound {
    const PhysicalType* values;
    int32_t scale;

    IRS_FORCE_INLINE size_t Render(uint8_t* dst, duckdb::idx_t idx) const {
      const auto value = values[idx];
      return RenderNumericBinary(dst, NumberText::Magnitude(value), value < 0,
                                 scale);
    }
  };

  static Bound Bind(const RUVF& vdata) {
    return {
      duckdb::UnifiedVectorFormat::GetDataUnsafe<PhysicalType>(vdata.unified),
      irs::utils::downCast<duckdb::DecimalTypeInfo>(
        vdata.logical_type.GetTypeInfo())
        .scale};
  }
};

template<typename T>
struct IntegerNumericBinCore {
  using Value = T;
  static constexpr uint32_t kMaxBytes = kNumericBinaryMaxBytes<T>;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value v) {
    if constexpr (std::is_same_v<T, duckdb::uhugeint_t>) {
      return RenderNumericBinary(dst, NumberText::Wide{v.upper, v.lower}, false,
                                 0);
    } else {
      return RenderNumericBinary(dst, NumberText::Magnitude(v), v < 0, 0);
    }
  }
};

using UbigintBinCore = IntegerNumericBinCore<uint64_t>;
using HugeintBinCore = IntegerNumericBinCore<duckdb::hugeint_t>;
using UhugeintBinCore = IntegerNumericBinCore<duckdb::uhugeint_t>;

std::string TypeText(const duckdb::string_t& raw) {
  return duckdb::TypeValue::GetType(duckdb::Value::TYPE(raw)).ToString();
}

struct TypeBinCore {};
struct BignumBinCore {};

duckdb::ByteSet ByteaSpecials(char last_control, char first_high) {
  duckdb::ByteSet set;
  set.AddRange('\0', last_control);
  set.AddRange(first_high, '\xff');
  set.Add('\\');
  return set;
}

const duckdb::ByteSet kByteaSpecials = ByteaSpecials('\x1f', '\x7f');
const duckdb::ByteSet kEncodeSpecials = ByteaSpecials('\0', '\x80');

const duckdb::ByteSet& SpecialsOf(ByteaEscape form) {
  return form == ByteaEscape::Encode ? kEncodeSpecials : kByteaSpecials;
}

struct BoolBinCore {
  using Value = bool;
  static constexpr uint32_t kMaxBytes = 1;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value v) {
    *reinterpret_cast<bool*>(dst) = v;
    return 1;
  }
};

template<typename Read, typename Wire = Read>
struct IntBinCore {
  using Value = Read;
  static constexpr uint32_t kMaxBytes = sizeof(Wire);
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value v) {
    absl::big_endian::Store(dst, static_cast<Wire>(v));
    return sizeof(Wire);
  }
};

struct TidBinCore {
  using Value = int64_t;
  static constexpr uint32_t kMaxBytes = kTidBytes;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value tid) {
    TidSend(tid, dst);
    return kTidBytes;
  }
};

template<bool kMac8>
struct MacBinCore {
  using Value = uint64_t;
  static constexpr uint32_t kMaxBytes = kMac8 ? kMacaddr8Bytes : kMacaddrBytes;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value mac) {
    MacSend(mac, kMaxBytes, dst);
    return kMaxBytes;
  }
};

struct OidBinCore {
  using Value = int64_t;
  static constexpr uint32_t kMaxBytes = 4;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value value) {
    const auto oid = static_cast<uint64_t>(value);
    if (oid != WireOid(oid)) {
      SDB_WARN(HTTP, "reg* OID ", oid,
               " truncated to 32-bit for binary wire protocol");
    }
    absl::big_endian::Store32(dst, WireOid(oid));
    return 4;
  }
};

template<typename T>
struct FloatBinCore {
  using Value = T;
  static constexpr uint32_t kMaxBytes = sizeof(T);
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value v) {
    absl::big_endian::Store(dst, v);
    return sizeof(T);
  }
};

struct MoneyBinCore {
  using Value = duckdb::hugeint_t;
  static constexpr uint32_t kMaxBytes = sizeof(int64_t);
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static void Check(Value money) { MoneyCents(money); }
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value money) {
    absl::big_endian::Store(dst, MoneyCents(money));
    return sizeof(int64_t);
  }
};

template<typename T, typename Finite>
T InfinityToWire(T value, Finite finite) {
  if (value == std::numeric_limits<T>::max()) {
    return value;
  }
  if (value == -std::numeric_limits<T>::max()) {
    return std::numeric_limits<T>::min();
  }
  return finite(value);
}

template<typename T>
[[gnu::cold]] T OutOfRangeToWire(T value, std::string_view type) {
  constexpr T kMinusInfinity = -std::numeric_limits<T>::max();
  return InfinityToWire(std::max(value, kMinusInfinity), [&](T) -> T {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
                    ERR_MSG(type, " out of range"));
  });
}

template<typename T, int64_t kGap, int64_t kScale>
T ShiftToWire(T value, std::string_view type) {
  constexpr int64_t kLow = kScale == 1
                             ? std::numeric_limits<T>::min() + 1 + kGap
                             : std::numeric_limits<T>::min() / kScale + kGap;
  constexpr int64_t kHigh = kScale == 1
                              ? std::numeric_limits<T>::max() - 1
                              : std::numeric_limits<T>::max() / kScale + kGap;
  if (kLow <= value && value <= kHigh) [[likely]] {
    return static_cast<T>((value - kGap) * kScale);
  }
  return OutOfRangeToWire(value, type);
}

int64_t TimestampSecondsToWire(int64_t value) {
  return ShiftToWire<int64_t, kGapSec, 1'000'000>(value, "timestamp");
}

int64_t TimestampMillisToWire(int64_t value) {
  return ShiftToWire<int64_t, kGapMs, 1000>(value, "timestamp");
}

int64_t TimestampNanosToWire(int64_t value) {
  return InfinityToWire(value, [](int64_t v) {
    return duckdb::DateTrunc::FloorDiv<int64_t>(v, 1000) - kGapUs;
  });
}

int64_t TimestampMicrosToWire(int64_t value) {
  return ShiftToWire<int64_t, kGapUs, 1>(value, "timestamp");
}

int32_t DateDaysToWire(int32_t days) {
  return ShiftToWire<int32_t, kGapDays, 1>(days, "date");
}

template<typename T, int64_t (*kToWire)(int64_t)>
struct Int64WireCore {
  using Value = T;
  static constexpr uint32_t kMaxBytes = 8;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static void Check(Value value) { kToWire(value.value); }
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value value) {
    absl::big_endian::Store64(dst, kToWire(value.value));
    return 8;
  }
};

using TimestampSecBinCore =
  Int64WireCore<duckdb::timestamp_sec_t, TimestampSecondsToWire>;
using TimestampMsBinCore =
  Int64WireCore<duckdb::timestamp_ms_t, TimestampMillisToWire>;
using TimestampBinCore =
  Int64WireCore<duckdb::timestamp_t, TimestampMicrosToWire>;
using TimestampNsBinCore =
  Int64WireCore<duckdb::timestamp_ns_t, TimestampNanosToWire>;
using TimestampTzBinCore =
  Int64WireCore<duckdb::timestamp_tz_t, TimestampMicrosToWire>;
using TimestampTzNsBinCore =
  Int64WireCore<duckdb::timestamp_tz_ns_t, TimestampNanosToWire>;

template<typename T>
struct TimeBinCore {
  using Value = T;
  static constexpr uint32_t kMaxBytes = 8;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value time) {
    absl::big_endian::Store64(
      dst, time.value / (T::PRECISION / duckdb::dtime_t::PRECISION));
    return 8;
  }
};

struct TimeTzBinCore {
  using Value = duckdb::dtime_tz_t;
  static constexpr uint32_t kMaxBytes = 12;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value tz) {
    // PG binary: int64 time_micros + int32 zone (seconds WEST of UTC).
    // DuckDB offset() is seconds EAST, so negate.
    absl::big_endian::Store64(dst, tz.time().value);
    absl::big_endian::Store32(dst + 8, -tz.offset());
    return 12;
  }
};

struct BitBinCore {};

struct DateBinCore {
  using Value = duckdb::date_t;
  static constexpr uint32_t kMaxBytes = 4;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static void Check(Value date) { DateDaysToWire(date.days); }
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value date) {
    absl::big_endian::Store32(dst, DateDaysToWire(date.days));
    return 4;
  }
};

struct IntervalBinCore {
  using Value = duckdb::interval_t;
  static constexpr uint32_t kMaxBytes = 16;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value interval) {
    // PG binary: microseconds(8) + days(4) + months(4)
    absl::big_endian::Store64(dst, interval.micros);
    absl::big_endian::Store32(dst + 8, interval.days);
    absl::big_endian::Store32(dst + 12, interval.months);
    return 16;
  }
};

struct UuidBinCore {
  using Value = duckdb::hugeint_t;
  static constexpr uint32_t kMaxBytes = 16;
  static constexpr bool kFixed = true;
  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, Value uuid) {
    duckdb::BaseUUID::ToBlob(uuid, dst);
    return kMaxBytes;
  }
};

SerializationCaches& Caches(SerializationContext& context) {
  if (!context.caches) {
    context.caches = std::make_unique<SerializationCaches>();
  }
  return *context.caches;
}

const RemoteType* RemoteChild(const RemoteType* remote, size_t i) noexcept {
  return remote && i < remote->children.size() ? &remote->children[i] : nullptr;
}

uint32_t RemoteOid(const RemoteType* remote, uint32_t fallback) noexcept {
  return remote && remote->oid != 0 ? remote->oid : fallback;
}

struct RecordBinCore {};
struct RangeBinCore {};
struct MultirangeBinCore {};
struct ArrayBinCore {};
struct TsqueryBinCore {};

template<Geometric kKind>
struct GeometricBinCore {};

template<typename Core, uint64_t ElementOID>
struct VectorArrayCore {};

// PG `inet` (OID 869). STRUCT entries: [0]=ip_type (1=IPv4, 2=IPv6),
// [1]=address (signed hugeint, IPv6 top bit flipped for sort order), [2]=mask.
IRS_FORCE_INLINE void ReadInet(const RUVF& vdata, duckdb::idx_t row,
                               INET_IPAddress& inet) {
  const auto& c0 = vdata.children[kInetIpTypeChild].unified;
  const auto& c1 = vdata.children[kInetAddressChild].unified;
  const auto& c2 = vdata.children[kInetMaskChild].unified;
  const auto ip_type =
    duckdb::UnifiedVectorFormat::GetData<uint8_t>(c0)[c0.sel->get_index(row)];
  const auto stored = duckdb::UnifiedVectorFormat::GetData<duckdb::hugeint_t>(
    c1)[c1.sel->get_index(row)];
  const auto mask =
    duckdb::UnifiedVectorFormat::GetData<uint16_t>(c2)[c2.sel->get_index(row)];
  inet.type = static_cast<INET_IPAddressType>(ip_type);
  inet.address.lower = stored.lower;
  inet.address.upper = static_cast<uint64_t>(stored.upper);
  if (inet.type == INET_IP_ADDRESS_V6) {
    inet.address.upper ^= kInetV6SortBit;
  }
  inet.mask = mask;
}

template<bool Cidr>
struct InetBinCore {
  static constexpr uint32_t kMaxBytes =
    sizeof(InetWireHeader) + kInetWireV6Size;

  struct Bound {
    const RUVF* vdata;

    IRS_FORCE_INLINE size_t Render(uint8_t* dst, duckdb::idx_t row) const {
      return InetBinCore::Render(dst, *vdata, row);
    }
  };

  static Bound Bind(const RUVF& vdata) { return {&vdata}; }

  IRS_FORCE_INLINE static size_t Render(uint8_t* dst, const RUVF& vdata,
                                        duckdb::idx_t row) {
    INET_IPAddress inet;
    ReadInet(vdata, row, inet);
    const bool is_v6 = inet.type == INET_IP_ADDRESS_V6;
    const InetWireHeader header{
      .family = is_v6 ? kPgsqlAfInet6 : kPgsqlAfInet,
      .bits = static_cast<uint8_t>(inet.mask),
      .is_cidr = Cidr,
      .size = is_v6 ? kInetWireV6Size : kInetWireV4Size,
    };
    std::memcpy(dst, &header, sizeof(header));
    auto* address = dst + sizeof(header);
    if (is_v6) {
      absl::big_endian::Store64(address, inet.address.upper);
      absl::big_endian::Store64(address + sizeof(uint64_t), inet.address.lower);
    } else {
      absl::big_endian::Store32(address,
                                static_cast<uint32_t>(inet.address.lower));
    }
    return sizeof(header) + header.size;
  }
};

template<typename C>
concept SizedCore = requires { C::kMaxBytes; };

// A core that consumes only the resolved physical value (no type/context).
template<typename C>
concept ValueCore = requires { typename C::Value; };

template<typename Core>
concept FixedCore = SizedCore<Core> && requires { Core::kFixed; };

template<typename Core>
IRS_FORCE_INLINE auto SizedRenderer(const RUVF& data) {
  if constexpr (ValueCore<Core>) {
    const auto* values =
      duckdb::UnifiedVectorFormat::GetDataUnsafe<typename Core::Value>(
        data.unified);
    return [values](char* out, duckdb::idx_t idx) IRS_FORCE_INLINE {
      return Core::Render(reinterpret_cast<uint8_t*>(out), values[idx]);
    };
  } else {
    return [bound = Core::Bind(data)](char* out, duckdb::idx_t idx)
             IRS_FORCE_INLINE {
               return bound.Render(reinterpret_cast<uint8_t*>(out), idx);
             };
  }
}

template<typename Core>
IRS_FORCE_INLINE void CheckValue(const RUVF& data, duckdb::idx_t idx) {
  if constexpr (requires { &Core::Check; }) {
    Core::Check(
      duckdb::UnifiedVectorFormat::GetDataUnsafe<typename Core::Value>(
        data.unified)[idx]);
  }
}

constexpr size_t kMinRowGroupBytes = 4 << 10;
constexpr size_t kMaxRowGroupBytes = 128 << 10;

struct NoCore {};

template<typename Visit>
auto VisitRegCore(RegKind kind, Visit&& visit) {
  using enum PgTypeOID;
  switch (kind) {
    case RegKind::Type:
      return visit.template operator()<OidBinCore, kRegtype>();
    case RegKind::Class:
      return visit.template operator()<OidBinCore, kRegclass>();
    case RegKind::Namespace:
      return visit.template operator()<OidBinCore, kRegnamespace>();
    case RegKind::Proc:
      return visit.template operator()<OidBinCore, kRegproc>();
    case RegKind::Procedure:
      return visit.template operator()<OidBinCore, kRegprocedure>();
    case RegKind::Oper:
      return visit.template operator()<OidBinCore, kRegoper>();
    case RegKind::Operator:
      return visit.template operator()<OidBinCore, kRegoperator>();
    case RegKind::Role:
      return visit.template operator()<OidBinCore, kRegrole>();
    case RegKind::Config:
      return visit.template operator()<OidBinCore, kRegconfig>();
    case RegKind::Dictionary:
      return visit.template operator()<OidBinCore, kRegdictionary>();
    case RegKind::Collation:
      return visit.template operator()<OidBinCore, kRegcollation>();
  }
  SDB_UNREACHABLE();
}

template<typename Visit>
auto VisitBinCore(const duckdb::LogicalType& type, Visit&& visit) {
  using enum duckdb::LogicalTypeId;
  using enum PgTypeOID;
  if (type.IsDomain() && IsArrayDimension(type)) {
    return visit.template operator()<ArrayBinCore, kDynamicOid>();
  }
  switch (type.id()) {
    case BOOLEAN:
      return visit.template operator()<BoolBinCore, kBool>();
    case TINYINT:
      return visit.template operator()<IntBinCore<int8_t, int16_t>, kInt2>();
    case UTINYINT:
      return visit.template operator()<IntBinCore<uint8_t, int16_t>, kInt2>();
    case SMALLINT:
      return visit.template operator()<IntBinCore<int16_t>, kInt2>();
    case USMALLINT:
      return visit.template operator()<IntBinCore<uint16_t, int32_t>, kInt4>();
    case INTEGER:
      return visit.template operator()<IntBinCore<int32_t>, kInt4>();
    case UINTEGER:
      return visit.template operator()<IntBinCore<uint32_t, int64_t>, kInt8>();
    case BIGINT:
      if (const auto reg = RegKindOf(type)) {
        return VisitRegCore(*reg, visit);
      }
      if (IsOid(type)) {
        return visit.template operator()<OidBinCore, kOid>();
      }
      if (IsXid(type)) {
        return visit.template operator()<OidBinCore, kXid>();
      }
      if (IsCid(type)) {
        return visit.template operator()<OidBinCore, kCid>();
      }
      if (IsTid(type)) {
        return visit.template operator()<TidBinCore, kTid>();
      }
      return visit.template operator()<IntBinCore<int64_t>, kInt8>();
    case UBIGINT:
      if (IsXid8(type)) {
        return visit.template operator()<IntBinCore<uint64_t>, kXid8>();
      }
      if (IsPgLsn(type)) {
        return visit.template operator()<IntBinCore<uint64_t>, kPgLsn>();
      }
      if (IsMacaddr(type)) {
        return visit.template operator()<MacBinCore<false>, kMacaddr>();
      }
      if (IsMacaddr8(type)) {
        return visit.template operator()<MacBinCore<true>, kMacaddr8>();
      }
      return visit.template operator()<UbigintBinCore, kNumeric>();
    case HUGEINT:
      return visit.template operator()<HugeintBinCore, kNumeric>();
    case UHUGEINT:
      return visit.template operator()<UhugeintBinCore, kNumeric>();
    case BIGNUM:
      return visit.template operator()<BignumBinCore, kNumeric>();
    case TYPE:
      return visit.template operator()<TypeBinCore, kText>();
    case FLOAT:
      return visit.template operator()<FloatBinCore<float>, kFloat4>();
    case DOUBLE:
      return visit.template operator()<FloatBinCore<double>, kFloat8>();
    case DECIMAL:
      if (IsMoney(type)) {
        return visit.template operator()<MoneyBinCore, kMoney>();
      }
      switch (type.InternalType()) {
        using enum duckdb::PhysicalType;
        case INT16:
          return visit.template operator()<DecimalBinCore<int16_t>, kNumeric>();
        case INT32:
          return visit.template operator()<DecimalBinCore<int32_t>, kNumeric>();
        case INT64:
          return visit.template operator()<DecimalBinCore<int64_t>, kNumeric>();
        case INT128:
          return visit
            .template operator()<DecimalBinCore<duckdb::hugeint_t>, kNumeric>();
        default:
          return visit.template operator()<NoCore, kDynamicOid>();
      }
    case CHAR:
    case VARCHAR:
      if (type.IsJSONType()) {
        return visit.template operator()<StringBinCore, kJson>();
      }
      if (IsName(type)) {
        return visit.template operator()<StringBinCore, kName>();
      }
      if (IsChar(type)) {
        return visit.template operator()<CharBinCore, kChar>();
      }
      if (IsXml(type)) {
        return visit.template operator()<XmlBinCore, kXml>();
      }
      return visit.template operator()<StringBinCore, kText>();
    case BLOB:
      return visit.template operator()<StringBinCore, kBytea>();
    case GEOMETRY:
      return visit.template operator()<StringBinCore, kGeometry>();
    case DATE:
      return visit.template operator()<DateBinCore, kDate>();
    case TIME:
      return visit.template operator()<TimeBinCore<duckdb::dtime_t>, kTime>();
    case TIME_NS:
      return visit
        .template operator()<TimeBinCore<duckdb::dtime_ns_t>, kTime>();
    case TIME_TZ:
      return visit.template operator()<TimeTzBinCore, kTimetz>();
    case TIMESTAMP_SEC:
      return visit.template operator()<TimestampSecBinCore, kTimestamp>();
    case TIMESTAMP_MS:
      return visit.template operator()<TimestampMsBinCore, kTimestamp>();
    case TIMESTAMP:
      return visit.template operator()<TimestampBinCore, kTimestamp>();
    case TIMESTAMP_NS:
      return visit.template operator()<TimestampNsBinCore, kTimestamp>();
    case TIMESTAMP_TZ:
      return visit.template operator()<TimestampTzBinCore, kTimestamptz>();
    case TIMESTAMP_TZ_NS:
      return visit.template operator()<TimestampTzNsBinCore, kTimestamptz>();
    case INTERVAL:
      return visit.template operator()<IntervalBinCore, kInterval>();
    case UUID:
      return visit.template operator()<UuidBinCore, kUuid>();
    case BIT:
      return visit.template operator()<BitBinCore, kVarbit>();
    case TUPLE:
    case STRUCT:
      if (IsInet(type)) {
        return visit.template operator()<InetBinCore<false>, kInet>();
      }
      if (IsCidr(type)) {
        return visit.template operator()<InetBinCore<true>, kCidr>();
      }
      if (IsTsquery(type)) {
        return visit.template operator()<TsqueryBinCore, kText>();
      }
      if (IsRange(type)) {
        return visit.template operator()<RangeBinCore, kDynamicOid>();
      }
      if (const auto geometric = GeometricOf(type)) {
        return irs::Resolve(*geometric, [&]<Geometric Kind> {
          return visit
            .template operator()<GeometricBinCore<Kind>, kDynamicOid>();
        });
      }
      return visit.template operator()<RecordBinCore, kDynamicOid>();
    case ENUM:
      return irs::Resolve<duckdb::EnumTypes>(
        duckdb::EnumType::GetPhysicalType(type), [&]<typename Index> {
          return visit.template operator()<EnumBinCore<Index>, kDynamicOid>();
        });
    case LIST:
      if (IsInt2vector(type)) {
        return visit.template
        operator()<VectorArrayCore<IntBinCore<int16_t>, kInt2>, kInt2Vector>();
      }
      if (IsOidvector(type)) {
        return visit
          .template operator()<VectorArrayCore<OidBinCore, kOid>, kOidvector>();
      }
      if (IsMultirange(type)) {
        return visit.template operator()<MultirangeBinCore, kDynamicOid>();
      }
      return visit.template operator()<NoCore, kDynamicOid>();
    default:
      return visit.template operator()<NoCore, kDynamicOid>();
  }
}

using duckdb::PutText;
using duckdb::TextColumn;
using duckdb::TextEscaping;
using duckdb::TextQuoting;

using TextNodePtr = std::unique_ptr<TextNode>;

duckdb::CsvQuoting CsvQuotingOf(const SerializationContext& ctx, bool force) {
  return {.quote = ctx.csv_quote,
          .escape = ctx.csv_escape,
          .end_marker = ctx.csv_single_column,
          .force = force,
          .null_str = ctx.copy_null,
          .specials = &ctx.csv_specials};
}

struct NestedQuote {
  duckdb::ByteSet specials;
  std::string wrap;
};

class ValueNode final : public TextNode {
 public:
  ValueNode(duckdb::LogicalType type, std::string null_text, char delimiter,
            std::optional<bool> csv_force,
            std::optional<NestedQuote> nested = std::nullopt)
    : _type{std::move(type)},
      _null_text{std::move(null_text)},
      _delimiter{delimiter},
      _csv_force{csv_force},
      _nested{std::move(nested)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    if (_csv_force) {
      _csv = CsvQuotingOf(context, *_csv_force);
    }
    return _column.Bind<duckdb::TextForm::Postgres>(
      _type, data.unified,
      {.null_text = _null_text,
       .zone = context.tz_zone.get(),
       .escaped_delimiter = _delimiter,
       .extra_float_digits = context.extra_float_digits,
       .csv = _csv_force ? &_csv : nullptr,
       .quote_specials = _nested ? &_nested->specials : nullptr,
       .wrap = _nested ? std::string_view{_nested->wrap} : std::string_view{}});
  }

 private:
  duckdb::LogicalType _type;
  std::string _null_text;
  char _delimiter;
  std::optional<bool> _csv_force;
  std::optional<NestedQuote> _nested;
  duckdb::CsvQuoting _csv{};
  duckdb::ValueTextColumn _column;
};

class QuotedNode final : public TextNode {
 public:
  QuotedNode(TextNodePtr raw, TextQuoting quoting, TextEscaping escaping,
             std::string wrap, char separator, std::string null_text,
             bool csv_force = false)
    : _raw{std::move(raw)},
      _quoting{quoting},
      _separator{separator},
      _csv_force{csv_force},
      _escaping{std::move(escaping)},
      _wrap{std::move(wrap)},
      _null_text{std::move(null_text)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    if (_quoting == TextQuoting::Csv) {
      _csv = CsvQuotingOf(context, _csv_force);
    }
    const duckdb::TextQuotedFraming framing{
      .quoting = _quoting,
      .separator = _separator,
      .escaping = &_escaping,
      .wrap = _wrap,
      .null_text = _null_text,
      .csv = &_csv,
    };
    if (!_raw) {
      return _column.BindStrings(data.unified, framing);
    }
    return _column.BindRendered(_raw->Bind(data, context), data.unified,
                                framing);
  }

 private:
  TextNodePtr _raw;
  TextQuoting _quoting;
  char _separator;
  bool _csv_force;
  TextEscaping _escaping;
  std::string _wrap;
  std::string _null_text;
  duckdb::CsvQuoting _csv{};
  duckdb::TextQuotedColumn _column;
};

class ListNode final : public TextNode {
 public:
  ListNode(TextNodePtr child, const TextEscaping& level, std::string_view open,
           std::string_view close, std::string_view separator,
           std::string null_text, duckdb::idx_t array_size)
    : _child{std::move(child)},
      _open{level.Escape(open)},
      _close{level.Escape(close)},
      _separator{level.Escape(separator)},
      _null_text{std::move(null_text)},
      _array_size{array_size} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    return _column.Bind(data.unified, _child->Bind(data.children[0], context),
                        {_open, _close, _separator, _null_text}, _array_size);
  }

 private:
  TextNodePtr _child;
  std::string _open;
  std::string _close;
  std::string _separator;
  std::string _null_text;
  duckdb::idx_t _array_size;
  duckdb::TextListColumn _column;
};

class RecordNode final : public TextNode {
 public:
  struct Syntax {
    std::string open;
    std::string separator;
    std::string close;
    std::string null_text;
    std::vector<std::string> prefixes;
    bool framed = false;
  };

  RecordNode(std::vector<TextNodePtr> fields, Syntax syntax)
    : _fields{std::move(fields)}, _syntax{std::move(syntax)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    _columns.resize(_fields.size());
    for (size_t i = 0; i < _fields.size(); ++i) {
      _columns[i] = _fields[i]->Bind(data.children[i], context);
      if (_syntax.framed) {
        _columns[i].prefix = _syntax.prefixes[i];
        _columns[i].framed = &data.children[i].unified;
      }
    }
    return _column.Bind(_columns, {.delimiter = _syntax.separator,
                                   .before = _syntax.open,
                                   .after = _syntax.close,
                                   .row_validity = &data.unified,
                                   .null_row = _syntax.null_text});
  }

 private:
  std::vector<TextNodePtr> _fields;
  Syntax _syntax;
  std::vector<TextColumn> _columns;
  duckdb::TextNestedColumn _column;
};

class RangeText {
 public:
  RangeText(const TextEscaping& level, std::string null_text)
    : _lower_inclusive{level.Escape("[")},
      _lower_exclusive{level.Escape("(")},
      _upper_inclusive{level.Escape("]")},
      _upper_exclusive{level.Escape(")")},
      _separator{level.Escape(",")},
      _empty{level.Escape("empty")},
      _null_text{std::move(null_text)} {}

  size_t NullSize() const { return _null_text.size(); }
  size_t EmptySize() const { return _empty.size(); }
  size_t FrameSize(uint8_t flags) const {
    return LowerBracket(flags).size() + _separator.size() +
           UpperBracket(flags).size();
  }
  static constexpr size_t BoundFrameSize() { return 0; }

  char* PutNull(char* out) const { return PutText(out, _null_text); }
  char* PutEmpty(char* out, uint8_t) const { return PutText(out, _empty); }
  char* PutLower(char* out, uint8_t flags) const {
    return PutText(out, LowerBracket(flags));
  }
  char* PutBetween(char* out) const { return PutText(out, _separator); }
  char* PutUpper(char* out, uint8_t flags) const {
    return PutText(out, UpperBracket(flags));
  }
  static char* PutBoundFrame(char* out, uint32_t) { return out; }

 private:
  const std::string& LowerBracket(uint8_t flags) const {
    return flags & kRangeLowerInclusive ? _lower_inclusive : _lower_exclusive;
  }
  const std::string& UpperBracket(uint8_t flags) const {
    return flags & kRangeUpperInclusive ? _upper_inclusive : _upper_exclusive;
  }

  std::string _lower_inclusive;
  std::string _lower_exclusive;
  std::string _upper_inclusive;
  std::string _upper_exclusive;
  std::string _separator;
  std::string _empty;
  std::string _null_text;
};

struct RangeBinary {
  static constexpr size_t NullSize() { return 0; }
  static constexpr size_t EmptySize() { return 1; }
  static constexpr size_t FrameSize(uint8_t) { return 1; }
  static constexpr size_t BoundFrameSize() { return sizeof(uint32_t); }

  static char* PutNull(char* out) { return out; }
  static char* PutEmpty(char* out, uint8_t flags) {
    return PutLower(out, flags);
  }
  static char* PutLower(char* out, uint8_t flags) {
    *out = static_cast<char>(flags);
    return out + 1;
  }
  static char* PutBetween(char* out) { return out; }
  static char* PutUpper(char* out, uint8_t) { return out; }
  static char* PutBoundFrame(char* out, uint32_t size) {
    absl::big_endian::Store32(out, size);
    return out + sizeof(size);
  }
};

template<typename Syntax>
class RangeNode final : public TextNode {
 public:
  RangeNode(TextNodePtr lower, TextNodePtr upper, Syntax syntax)
    : _lower{std::move(lower)},
      _upper{std::move(upper)},
      _syntax{std::move(syntax)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    _data = &data;
    _lower_column = _lower->Bind(data.children[kRangeLowerChild], context);
    _upper_column = _upper->Bind(data.children[kRangeUpperChild], context);
    return {.size = Size, .write = Write, .state = this};
  }

 private:
  static constexpr uint8_t kNullRange = 0xFF;

  static bool Writes(uint8_t flags, uint8_t infinite) {
    return flags != kNullRange && !(flags & (kRangeEmpty | infinite));
  }

  static void Size(const TextColumn& column, duckdb::idx_t begin,
                   duckdb::idx_t count, uint32_t* sizes) {
    // Not auto: clang misses uses through a dependent auto and calls the
    // members unused: https://github.com/llvm/llvm-project/issues/237370
    RangeNode& self = *static_cast<RangeNode*>(const_cast<void*>(column.state));
    const auto& syntax = self._syntax;
    self._first = begin;
    self._flags.resize(count);
    self._lower_sizes.resize(count);
    self._upper_sizes.resize(count);
    if (count != 0) {
      self._lower_column.size(self._lower_column, begin, count,
                              self._lower_sizes.data());
      self._upper_column.size(self._upper_column, begin, count,
                              self._upper_sizes.data());
    }
    const duckdb::VectorRows rows{self._data->unified};
    size_t trash = 1;
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      const auto flags =
        rows.Valid(idx) ? ReadRangeFlags(*self._data, idx) : kNullRange;
      self._flags[i] = flags;
      const bool lower = Writes(flags, kRangeLowerInfinite);
      const bool upper = Writes(flags, kRangeUpperInfinite);
      trash =
        std::max<size_t>(trash, std::max(lower ? 0 : self._lower_sizes[i],
                                         upper ? 0 : self._upper_sizes[i]));
      if (flags == kNullRange) {
        sizes[i] = static_cast<uint32_t>(syntax.NullSize());
        continue;
      }
      if (flags & kRangeEmpty) {
        sizes[i] = static_cast<uint32_t>(syntax.EmptySize());
        continue;
      }
      const auto bound = [&](bool written, uint32_t size) {
        return written ? syntax.BoundFrameSize() + size : 0;
      };
      sizes[i] = static_cast<uint32_t>(syntax.FrameSize(flags) +
                                       bound(lower, self._lower_sizes[i]) +
                                       bound(upper, self._upper_sizes[i]));
    }
    self._trash.resize(trash);
  }

  static void Write(const TextColumn& column, duckdb::idx_t begin,
                    duckdb::idx_t count, char** cursors) {
    // Not auto: clang misses uses through a dependent auto and calls the
    // members unused: https://github.com/llvm/llvm-project/issues/237370
    RangeNode& self = *static_cast<RangeNode*>(const_cast<void*>(column.state));
    const auto& syntax = self._syntax;
    self._lower_cursors.resize(count);
    self._upper_cursors.resize(count);
    char* trash = self._trash.data();
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto slot = begin + i - self._first;
      const auto flags = self._flags[slot];
      char*& out = cursors[i];
      self._lower_cursors[i] = trash;
      self._upper_cursors[i] = trash;
      if (flags == kNullRange) {
        out = syntax.PutNull(out);
        continue;
      }
      if (flags & kRangeEmpty) {
        out = syntax.PutEmpty(out, flags);
        continue;
      }
      out = syntax.PutLower(out, flags);
      if (Writes(flags, kRangeLowerInfinite)) {
        out = syntax.PutBoundFrame(out, self._lower_sizes[slot]);
        self._lower_cursors[i] = out;
        out += self._lower_sizes[slot];
      }
      out = syntax.PutBetween(out);
      if (Writes(flags, kRangeUpperInfinite)) {
        out = syntax.PutBoundFrame(out, self._upper_sizes[slot]);
        self._upper_cursors[i] = out;
        out += self._upper_sizes[slot];
      }
      out = syntax.PutUpper(out, flags);
    }
    if (count != 0) {
      self._lower_column.write(self._lower_column, begin, count,
                               self._lower_cursors.data());
      self._upper_column.write(self._upper_column, begin, count,
                               self._upper_cursors.data());
    }
  }

  TextNodePtr _lower;
  TextNodePtr _upper;
  Syntax _syntax;
  const RUVF* _data = nullptr;
  TextColumn _lower_column;
  TextColumn _upper_column;
  duckdb::idx_t _first = 0;
  std::vector<uint8_t> _flags;
  std::vector<uint32_t> _lower_sizes;
  std::vector<uint32_t> _upper_sizes;
  std::vector<char*> _lower_cursors;
  std::vector<char*> _upper_cursors;
  std::vector<char> _trash;
};

class NullNode final : public TextNode {
 public:
  explicit NullNode(std::string null_text) : _null_text{std::move(null_text)} {}

  TextColumn Bind(const RUVF&, const SerializationContext&) final {
    return {.size = Size, .write = Write, .state = this};
  }

 private:
  static void Size(const TextColumn& column, duckdb::idx_t, duckdb::idx_t count,
                   uint32_t* sizes) {
    const auto& self = *static_cast<const NullNode*>(column.state);
    std::fill_n(sizes, count, static_cast<uint32_t>(self._null_text.size()));
  }

  static void Write(const TextColumn& column, duckdb::idx_t,
                    duckdb::idx_t count, char** cursors) {
    const auto& self = *static_cast<const NullNode*>(column.state);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      cursors[i] = PutText(cursors[i], self._null_text);
    }
  }

  std::string _null_text;
};

std::string_view StringAt(const RUVF& data, duckdb::idx_t idx) {
  return duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(
           data.unified)[idx]
    .AsView();
}

template<typename T>
const T& ValueAt(const RUVF& data, duckdb::idx_t idx) {
  return duckdb::UnifiedVectorFormat::GetData<T>(data.unified)[idx];
}

struct StringRender {
  explicit StringRender(const RUVF& data)
    : strings{
        duckdb::UnifiedVectorFormat::GetData<duckdb::string_t>(data.unified)} {}

  std::string_view At(duckdb::idx_t idx) const { return strings[idx].AsView(); }

  const duckdb::string_t* strings;
};

struct ByteaHexRender : StringRender {
  using StringRender::StringRender;
  size_t Size(duckdb::idx_t idx) const { return 2 + 2 * At(idx).size(); }
  char* Write(duckdb::idx_t idx, char* out) const {
    const auto value = At(idx);
    ByteaOutHex(out, value);
    return out + 2 + 2 * value.size();
  }
};

struct ByteaEscapeRender : StringRender {
  using StringRender::StringRender;
  size_t Size(duckdb::idx_t idx) const { return ByteaOutEscapeLength(At(idx)); }
  char* Write(duckdb::idx_t idx, char* out) const {
    return ByteaOutEscape(out, At(idx));
  }
};

struct GeometryRender : StringRender {
  using StringRender::StringRender;
  size_t Size(duckdb::idx_t idx) const { return 2 * At(idx).size(); }
  char* Write(duckdb::idx_t idx, char* out) const {
    const auto bytes = At(idx);
    absl::BytesToHexStringInternal<true>(
      reinterpret_cast<const unsigned char*>(bytes.data()), out, bytes.size());
    return out + 2 * bytes.size();
  }
};

template<typename Index>
struct EnumRender {
  explicit EnumRender(const RUVF& data)
    : labels{duckdb::FlatVector::GetData<duckdb::string_t>(
        duckdb::EnumType::GetValuesInsertOrder(data.logical_type))},
      values{duckdb::UnifiedVectorFormat::GetData<Index>(data.unified)} {}

  uint32_t Size(duckdb::idx_t idx) const {
    return static_cast<uint32_t>(labels[values[idx]].GetSize());
  }
  char* Write(duckdb::idx_t idx, char* out) const {
    return PutText(out, labels[values[idx]].AsView());
  }

  const duckdb::string_t* labels;
  const Index* values;
};

struct BitRender : StringRender {
  using StringRender::StringRender;
  size_t Size(duckdb::idx_t idx) const {
    return duckdb::Bit::BitLength(strings[idx]);
  }
  char* Write(duckdb::idx_t idx, char* out) const {
    duckdb::Bit::ToString(strings[idx], out);
    return out + duckdb::Bit::BitLength(strings[idx]);
  }
};

struct TidRender {
  static constexpr size_t kMaxBytes = kTidBufferSize;
  static char* Write(const RUVF& data, duckdb::idx_t idx, char* out) {
    return out + WriteTid(ValueAt<int64_t>(data, idx), out);
  }
};

struct MoneyRender {
  static constexpr size_t kMaxBytes = kMoneyText;
  static char* Write(const RUVF& data, duckdb::idx_t idx, char* out) {
    return out + WriteMoney(ValueAt<duckdb::hugeint_t>(data, idx), out);
  }
};

struct LsnRender {
  static constexpr size_t kMaxBytes = kLsnBufferSize;
  static char* Write(const RUVF& data, duckdb::idx_t idx, char* out) {
    return out + WriteLsn(ValueAt<uint64_t>(data, idx), out);
  }
};

template<bool kMac8>
struct MacRender {
  static constexpr size_t kMaxBytes = kMacaddr8Text;
  static char* Write(const RUVF& data, duckdb::idx_t idx, char* out) {
    const auto mac = ValueAt<uint64_t>(data, idx);
    return out + (kMac8 ? WriteMacaddr8(mac, out) : WriteMacaddr(mac, out));
  }
};

template<bool Cidr>
struct InetRender {
  static constexpr size_t kMaxBytes = INET_MAX_LENGTH + 1;
  static char* Write(const RUVF& data, duckdb::idx_t idx, char* out) {
    INET_IPAddress inet;
    ReadInet(data, idx, inet);
    return out +
           (Cidr ? cidr_to_string(inet, out) : ipaddress_to_string(inet, out));
  }
};

struct AppendArgs {
  const RUVF* data = nullptr;
  const SerializationContext* context = nullptr;
  RegKind reg{};
  GeometricText geometric{};
};

struct TypeRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    out.append(TypeText(ValueAt<duckdb::string_t>(*args.data, idx)));
  }
};

struct BignumRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    const duckdb::bignum_t value{ValueAt<duckdb::string_t>(*args.data, idx)};
    const duckdb::BignumDigits number{value};
    const auto at = out.size();
    out.resize_and_overwrite(at + number.TextBound(), [&](char* data, size_t) {
      return number.WriteText(data + at) - data;
    });
  }
};

struct XmlRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    const auto xml = XmlOut(StringAt(*args.data, idx));
    out.append(xml.declaration);
    out.append(xml.body);
  }
};

struct RegRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    out.append(args.context->caches->reg_texts->Of(
      args.reg, static_cast<uint64_t>(ValueAt<int64_t>(*args.data, idx))));
  }
};

struct TsqueryRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    sdb::connector::WriteTSQueryRowText(
      *args.data, idx, [&](std::string_view text) { out.append(text); });
  }
};

struct GeometricRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    args.geometric.Write(*args.data, idx,
                         [&](std::string_view text) { out.append(text); });
  }
};

struct BitBinaryRender : StringRender {
  using StringRender::StringRender;
  static constexpr size_t kMaxBits = std::numeric_limits<int32_t>::max() - 7;
  size_t Size(duckdb::idx_t idx) const {
    if (duckdb::Bit::BitLength(strings[idx]) > kMaxBits) [[unlikely]] {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                      ERR_MSG("bit string length exceeds the maximum allowed (",
                              kMaxBits, ")"));
    }
    return sizeof(uint32_t) + duckdb::Bit::OctetLength(strings[idx]);
  }
  char* Write(duckdb::idx_t idx, char* out) const {
    // PG bit binary: int32 nBits + ceil(nBits/8) bytes, bits MSB-first from bit
    // 0 with trailing ZERO padding, where DuckDB pads at the front of byte 0
    // with one-bits.
    absl::big_endian::Store32(
      out, static_cast<uint32_t>(duckdb::Bit::BitLength(strings[idx])));
    duckdb::Bit::ToLeftAligned(
      strings[idx], reinterpret_cast<uint8_t*>(out) + sizeof(uint32_t));
    return out + sizeof(uint32_t) + duckdb::Bit::OctetLength(strings[idx]);
  }
};

struct BignumBinaryRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    static constexpr size_t kGroupDigits = 4;
    const auto text = duckdb::Bignum::BignumToVarchar(
      duckdb::bignum_t{ValueAt<duckdb::string_t>(*args.data, idx)});
    std::string_view digits{text};
    const bool is_negative = absl::ConsumePrefix(&digits, "-");
    if (digits == "0") {
      digits = {};
    }
    const auto groups = (digits.size() + kGroupDigits - 1) / kGroupDigits;
    if (groups > std::numeric_limits<int16_t>::max()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
                      ERR_MSG("value overflows numeric format"));
    }
    const auto at = out.size();
    out.resize_and_overwrite(
      at + kNumericHeader + groups * 2, [&](char* start, size_t size) {
        auto* data = reinterpret_cast<uint8_t*>(start) + at;
        PutNumericHeader(data, static_cast<uint32_t>(digits.size()),
                         is_negative, 0);
        data += kNumericHeader;
        while (!digits.empty()) {
          const auto group_size = (digits.size() - 1) % kGroupDigits + 1;
          uint16_t group = 0;
          for (const char digit : digits.substr(0, group_size)) {
            group = static_cast<uint16_t>(group * 10 + (digit - '0'));
          }
          absl::big_endian::Store16(data, group);
          data += 2;
          digits.remove_prefix(group_size);
        }
        return size;
      });
  }
};

template<Geometric kKind>
struct GeometricBinaryRender {
  static void Append(const AppendArgs& args, duckdb::idx_t idx,
                     std::string& out) {
    SendGeometric(kKind, *args.data, idx, [&](size_t size) {
      const auto at = out.size();
      out.resize(at + size);
      return reinterpret_cast<uint8_t*>(out.data()) + at;
    });
  }
};

template<typename Render>
class ExactNode final : public TextNode {
 public:
  explicit ExactNode(std::string null_text)
    : _null_text{std::move(null_text)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext&) final {
    _data = &data;
    _render.emplace(data);
    return {.size = Size, .write = Write, .state = this};
  }

 private:
  static void Size(const TextColumn& column, duckdb::idx_t begin,
                   duckdb::idx_t count, uint32_t* sizes) {
    // Not auto: clang misses uses through a dependent auto and calls
    // _null_text unused: https://github.com/llvm/llvm-project/issues/237370
    const ExactNode& self = *static_cast<const ExactNode*>(column.state);
    const auto& render = *self._render;
    const duckdb::VectorRows rows{self._data->unified};
    const auto null_size = static_cast<uint32_t>(self._null_text.size());
    size_t largest = 0;
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      const auto size = rows.Valid(idx) ? render.Size(idx) : null_size;
      if constexpr (sizeof(size) > sizeof(uint32_t)) {
        largest = std::max(largest, size);
      }
      sizes[i] = static_cast<uint32_t>(size);
    }
    duckdb::string_t::CheckedSize(largest);
  }

  static void Write(const TextColumn& column, duckdb::idx_t begin,
                    duckdb::idx_t count, char** cursors) {
    // Not auto: clang misses uses through a dependent auto and calls
    // _null_text unused: https://github.com/llvm/llvm-project/issues/237370
    const ExactNode& self = *static_cast<const ExactNode*>(column.state);
    const auto& render = *self._render;
    const duckdb::VectorRows rows{self._data->unified};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      cursors[i] = rows.Valid(idx) ? render.Write(idx, cursors[i])
                                   : PutText(cursors[i], self._null_text);
    }
  }

  std::string _null_text;
  const RUVF* _data = nullptr;
  std::optional<Render> _render;
};

template<typename Render>
class BoundedNode final : public TextNode {
 public:
  explicit BoundedNode(std::string null_text)
    : _null_text{std::move(null_text)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext&) final {
    _data = &data;
    return _column.Bind(Rows, std::max(Render::kMaxBytes, _null_text.size()),
                        this);
  }

 private:
  static void Rows(const void* state, duckdb::idx_t begin, duckdb::idx_t count,
                   char** cursors) {
    const auto& self = *static_cast<const BoundedNode*>(state);
    const auto& data = *self._data;
    const duckdb::VectorRows rows{data.unified};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      cursors[i] = rows.Valid(idx) ? Render::Write(data, idx, cursors[i])
                                   : PutText(cursors[i], self._null_text);
    }
  }

  std::string _null_text;
  const RUVF* _data = nullptr;
  duckdb::TextRenderedColumn _column;
};

template<typename Render>
class AppendedNode final : public TextNode {
 public:
  AppendedNode(std::string null_text, AppendArgs args)
    : _null_text{std::move(null_text)}, _args{args} {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    _args.data = &data;
    _args.context = &context;
    return _column.BindAppend(Rows, this);
  }

 private:
  static void Rows(const void* state, duckdb::idx_t begin, duckdb::idx_t count,
                   std::string& scratch, duckdb::idx_t* offsets) {
    // Not auto: clang misses uses through a dependent auto and calls
    // _null_text unused: https://github.com/llvm/llvm-project/issues/237370
    const AppendedNode& self = *static_cast<const AppendedNode*>(state);
    const duckdb::VectorRows rows{self._args.data->unified};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      offsets[i] = scratch.size();
      if (rows.Valid(idx)) {
        Render::Append(self._args, idx, scratch);
      } else {
        scratch.append(self._null_text);
      }
    }
    offsets[count] = scratch.size();
  }

  std::string _null_text;
  AppendArgs _args;
  duckdb::TextRenderedColumn _column;
};

template<bool kExact>
using RenderedUnless =
  std::conditional_t<kExact, std::monostate, duckdb::TextRenderedColumn>;

template<typename Core>
class SizedNode final : public TextNode {
 public:
  TextColumn Bind(const RUVF& data, const SerializationContext&) final {
    _data = &data;
    if constexpr (FixedCore<Core>) {
      return {.size = Size, .write = Write, .state = this};
    } else {
      return _rendered.Bind(Rows, Core::kMaxBytes, this);
    }
  }

 private:
  static void Size(const TextColumn& column, duckdb::idx_t begin,
                   duckdb::idx_t count, uint32_t* sizes) {
    const auto& data = *static_cast<const SizedNode*>(column.state)->_data;
    const duckdb::VectorRows rows{data.unified};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      const bool valid = rows.Valid(idx);
      if (valid) {
        CheckValue<Core>(data, idx);
      }
      sizes[i] = valid ? Core::kMaxBytes : 0;
    }
  }

  static void Write(const TextColumn& column, duckdb::idx_t begin,
                    duckdb::idx_t count, char** cursors) {
    Rows(column.state, begin, count, cursors);
  }

  static void Rows(const void* state, duckdb::idx_t begin, duckdb::idx_t count,
                   char** cursors) {
    const auto& data = *static_cast<const SizedNode*>(state)->_data;
    const duckdb::VectorRows rows{data.unified};
    const auto render = SizedRenderer<Core>(data);
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      if (rows.Valid(idx)) {
        cursors[i] += render(cursors[i], idx);
      }
    }
  }

  const RUVF* _data = nullptr;
  [[no_unique_address]] RenderedUnless<FixedCore<Core>> _rendered;
};

class UnsupportedNode final : public TextNode {
 public:
  explicit UnsupportedNode(duckdb::LogicalType type) : _type{std::move(type)} {}

  TextColumn Bind(const RUVF& data, const SerializationContext&) final {
    _data = &data;
    return {.size = Size, .write = Write, .state = this};
  }

 private:
  static void Size(const TextColumn& column, duckdb::idx_t begin,
                   duckdb::idx_t count, uint32_t* sizes) {
    const auto& self = *static_cast<const UnsupportedNode*>(column.state);
    const duckdb::VectorRows rows{self._data->unified};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      if (rows.Valid(rows.Index(begin + i))) {
        ThrowUnsupportedType(self._type);
      }
      sizes[i] = 0;
    }
  }

  static void Write(const TextColumn&, duckdb::idx_t, duckdb::idx_t, char**) {}

  duckdb::LogicalType _type;
  const RUVF* _data = nullptr;
};

inline constexpr size_t kLengthBytes = sizeof(uint32_t);
inline constexpr uint32_t kNullLength = std::numeric_limits<uint32_t>::max();

class ColumnLeaves {
 public:
  static constexpr bool kExact = true;

  explicit ColumnLeaves(TextNodePtr node) : _node{std::move(node)} {}

  void Bind(const RUVF& data, const SerializationContext& context) {
    _data = &data;
    _column = _node->Bind(data, context);
  }

  void Measure(duckdb::idx_t first, duckdb::idx_t last) {
    _first = first;
    _sizes.resize(last - first);
    if (first != last) {
      _column.size(_column, first, last - first, _sizes.data());
    }
  }

  size_t Size(duckdb::idx_t offset, duckdb::idx_t length) const {
    const auto* const sizes = _sizes.data() + (offset - _first);
    size_t size = length * kLengthBytes;
    for (duckdb::idx_t i = 0; i < length; ++i) {
      size += sizes[i];
    }
    return size;
  }

  class Writer {
   public:
    explicit Writer(ColumnLeaves& leaves)
      : _leaves{leaves},
        _rows{leaves._data->unified},
        _runs{leaves._column, leaves.Cursors()} {}

    IRS_FORCE_INLINE char* Write(duckdb::idx_t offset, duckdb::idx_t length,
                                 char* out, bool& has_null) {
      char** const cursors = _runs.Add({offset, length});
      const auto* const sizes =
        _leaves._sizes.data() + (offset - _leaves._first);
      for (duckdb::idx_t i = 0; i < length; ++i) {
        const bool valid = _rows.Valid(_rows.Index(offset + i));
        absl::big_endian::Store32(out, valid ? sizes[i] : kNullLength);
        out += kLengthBytes;
        cursors[i] = out;
        out += sizes[i];
        has_null |= !valid;
      }
      return out;
    }

    void Finish() const { _runs.Write(); }

   private:
    const ColumnLeaves& _leaves;
    duckdb::VectorRows _rows;
    duckdb::TextListRuns _runs;
  };

 private:
  char** Cursors() {
    _cursors.resize(_sizes.size());
    return _cursors.data();
  }

  TextNodePtr _node;
  const RUVF* _data = nullptr;
  TextColumn _column;
  duckdb::idx_t _first = 0;
  irs::ScratchVector<uint32_t> _sizes;
  irs::ScratchVector<char*> _cursors;
};

template<typename Core>
class SizedLeaves {
 public:
  static constexpr bool kExact = FixedCore<Core>;

  void Bind(const RUVF& data, const SerializationContext&) { _data = &data; }

  size_t Size(duckdb::idx_t offset, duckdb::idx_t length) const {
    static constexpr size_t kBytes = kLengthBytes + Core::kMaxBytes;
    if constexpr (!kExact) {
      return length * kBytes;
    }
    if constexpr (!requires { &Core::Check; }) {
      if (_data->unified.validity.CannotHaveNull()) {
        return length * kBytes;
      }
    }
    const duckdb::VectorRows rows{_data->unified};
    size_t nulls = 0;
    for (duckdb::idx_t i = 0; i < length; ++i) {
      const auto idx = rows.Index(offset + i);
      if (rows.Valid(idx)) {
        CheckValue<Core>(*_data, idx);
      } else {
        ++nulls;
      }
    }
    return length * kBytes - nulls * Core::kMaxBytes;
  }

  class Writer {
   public:
    explicit Writer(const SizedLeaves& leaves) : _data{*leaves._data} {}

    IRS_FORCE_INLINE char* Write(duckdb::idx_t offset, duckdb::idx_t length,
                                 char* out, bool& has_null) const {
      const duckdb::VectorRows rows{_data.unified};
      const auto render = SizedRenderer<Core>(_data);
      for (duckdb::idx_t i = 0; i < length; ++i) {
        const auto idx = rows.Index(offset + i);
        if (!rows.Valid(idx)) {
          absl::big_endian::Store32(out, kNullLength);
          out += kLengthBytes;
          has_null = true;
          continue;
        }
        const auto size = render(out + kLengthBytes, idx);
        absl::big_endian::Store32(out, static_cast<uint32_t>(size));
        out += kLengthBytes + size;
      }
      return out;
    }

    void Finish() const {}

   private:
    const RUVF& _data;
  };

 private:
  const RUVF* _data = nullptr;
};

enum class ArrayHead : uint8_t {
  Array,
  Vector,
  Multirange,
};

struct ArrayLayout {
  ArrayHead head = ArrayHead::Array;
  uint32_t oid = 0;
  uint32_t dimensions = 1;
};

template<typename Leaves>
class ArrayNode final : public TextNode {
 public:
  ArrayNode(ArrayLayout layout, Leaves leaves)
    : _layout{layout},
      _leaves{std::move(leaves)},
      _dimensions(layout.dimensions) {}

  TextColumn Bind(const RUVF& data, const SerializationContext& context) final {
    _data = &data;
    _entries = EntriesOf(data);
    const auto* leaves = &data.children[0];
    for (uint32_t i = 1; i < _layout.dimensions; ++i) {
      leaves = &leaves->children[0];
    }
    _leaves.Bind(*leaves, context);
    if constexpr (Leaves::kExact) {
      return {.size = Size, .write = Write, .state = this};
    } else {
      return _rendered.BindAppend(Append, this);
    }
  }

 private:
  using Writer = Leaves::Writer;

  static constexpr uint32_t kUnknownSize = std::numeric_limits<uint32_t>::max();

  static duckdb::ListEntries EntriesOf(const RUVF& lists) {
    if (lists.logical_type.id() == duckdb::LogicalTypeId::ARRAY) {
      return {.array_size = duckdb::ArrayType::GetSize(lists.logical_type)};
    }
    return {.entries =
              duckdb::UnifiedVectorFormat::GetDataUnsafe<duckdb::list_entry_t>(
                lists.unified)};
  }

  void SetDimension(size_t depth, duckdb::idx_t size) {
    auto& dimension = _dimensions[depth];
    if (dimension == kUnknownSize) {
      dimension = static_cast<uint32_t>(size);
    } else if (dimension != size) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("cannot represent a ragged array in the binary format; inner "
                "dimensions must all have the same length"));
    }
  }

  template<typename Visit>
  IRS_FORCE_INLINE void VisitLeaves(const duckdb::list_entry_t& list,
                                    Visit&& visit) {
    if (_layout.dimensions == 1) {
      if (list.length != 0) {
        visit(list.offset, list.length);
      }
    } else if (list.length != 0) {
      absl::c_fill(_dimensions, kUnknownSize);
      Descend(*_data, list, 0, visit);
    }
  }

  template<typename Visit>
  void Descend(const RUVF& lists, const duckdb::list_entry_t& list,
               size_t depth, Visit& visit) {
    SetDimension(depth, list.length);
    if (list.length == 0) {
      while (++depth < _dimensions.size()) {
        SetDimension(depth, 0);
      }
      return;
    }
    if (++depth == _dimensions.size()) {
      visit(list.offset, list.length);
      return;
    }
    const auto& children = lists.children[0];
    const auto entries = EntriesOf(children);
    const duckdb::VectorRows rows{children.unified};
    // A PG multi-dimensional array is rectangular and has no NULL sub-arrays.
    for (duckdb::idx_t i = 0; i < list.length; ++i) {
      const auto idx = rows.Index(list.offset + i);
      if (!rows.Valid(idx)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
          ERR_MSG("cannot represent a NULL sub-array in a binary "
                  "multi-dimensional array; use the text format"));
      }
      Descend(children, entries[idx], depth, visit);
    }
  }

  size_t HeadSize(duckdb::idx_t length) const {
    switch (_layout.head) {
      case ArrayHead::Array:
        // PG sends an empty array as ndim=0 with no dimension descriptors.
        return 12 + (length == 0 ? 0 : 8 * _dimensions.size());
      case ArrayHead::Vector:
        return 20;
      case ArrayHead::Multirange:
        return 4;
    }
    SDB_UNREACHABLE();
  }

  void PutHead(char* out, duckdb::idx_t length, bool has_null) const {
    const auto put = [&](size_t value) IRS_FORCE_INLINE {
      absl::big_endian::Store32(out, static_cast<uint32_t>(value));
      out += sizeof(uint32_t);
    };
    if (_layout.head == ArrayHead::Multirange) {
      put(length);
      return;
    }
    const bool is_vector = _layout.head == ArrayHead::Vector;
    put(length == 0 && !is_vector ? 0 : _dimensions.size());
    put(has_null);
    put(_layout.oid);
    if (_dimensions.size() == 1) {
      if (length != 0 || is_vector) {
        put(length);
        put(!is_vector);
      }
    } else if (length != 0) {
      for (const auto dimension : _dimensions) {
        put(dimension);
        put(1);
      }
    }
  }

  IRS_FORCE_INLINE char* PutArray(const duckdb::list_entry_t& list, char* head,
                                  Writer& writer) {
    char* out = head + HeadSize(list.length);
    bool has_null = false;
    VisitLeaves(
      list, [&](duckdb::idx_t offset, duckdb::idx_t length) IRS_FORCE_INLINE {
        out = writer.Write(offset, length, out, has_null);
      });
    PutHead(head, list.length, has_null);
    return out;
  }

  static void Size(const TextColumn& column, duckdb::idx_t begin,
                   duckdb::idx_t count, uint32_t* sizes) {
    auto& self = *static_cast<ArrayNode*>(const_cast<void*>(column.state));
    const duckdb::VectorRows rows{self._data->unified};
    if constexpr (requires { &Leaves::Measure; }) {
      auto first = std::numeric_limits<duckdb::idx_t>::max();
      duckdb::idx_t last = 0;
      for (duckdb::idx_t i = 0; i < count; ++i) {
        const auto idx = rows.Index(begin + i);
        if (rows.Valid(idx)) {
          self.VisitLeaves(self._entries[idx],
                           [&](duckdb::idx_t offset, duckdb::idx_t length)
                             IRS_FORCE_INLINE {
                               first = std::min(first, offset);
                               last = std::max(last, offset + length);
                             });
        }
      }
      self._leaves.Measure(std::min(first, last), last);
    }
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        sizes[i] = 0;
        continue;
      }
      const auto list = self._entries[idx];
      auto size = self.HeadSize(list.length);
      self.VisitLeaves(
        list, [&](duckdb::idx_t offset, duckdb::idx_t length) IRS_FORCE_INLINE {
          size += self._leaves.Size(offset, length);
        });
      sizes[i] = duckdb::string_t::CheckedSize(size);
    }
  }

  static void Write(const TextColumn& column, duckdb::idx_t begin,
                    duckdb::idx_t count, char** cursors) {
    auto& self = *static_cast<ArrayNode*>(const_cast<void*>(column.state));
    const duckdb::VectorRows rows{self._data->unified};
    Writer writer{self._leaves};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto idx = rows.Index(begin + i);
      if (rows.Valid(idx)) {
        cursors[i] = self.PutArray(self._entries[idx], cursors[i], writer);
      }
    }
    writer.Finish();
  }

  static void Append(const void* state, duckdb::idx_t begin,
                     duckdb::idx_t count, std::string& scratch,
                     duckdb::idx_t* offsets) {
    auto& self = *static_cast<ArrayNode*>(const_cast<void*>(state));
    const duckdb::VectorRows rows{self._data->unified};
    Writer writer{self._leaves};
    for (duckdb::idx_t i = 0; i < count; ++i) {
      const auto at = scratch.size();
      offsets[i] = at;
      const auto idx = rows.Index(begin + i);
      if (!rows.Valid(idx)) {
        continue;
      }
      const auto list = self._entries[idx];
      auto bound = self.HeadSize(list.length);
      self.VisitLeaves(
        list, [&](duckdb::idx_t offset, duckdb::idx_t length) IRS_FORCE_INLINE {
          bound += self._leaves.Size(offset, length);
        });
      scratch.resize_and_overwrite(at + bound, [&](char* data, size_t) {
        return self.PutArray(list, data + at, writer) - data;
      });
    }
    offsets[count] = scratch.size();
  }

  ArrayLayout _layout;
  Leaves _leaves;
  std::vector<uint32_t> _dimensions;
  const RUVF* _data = nullptr;
  duckdb::ListEntries _entries;
  [[no_unique_address]] RenderedUnless<Leaves::kExact> _rendered;
};

bool IsPlainString(const duckdb::LogicalType& type) {
  return (type.id() == duckdb::LogicalTypeId::VARCHAR ||
          type.id() == duckdb::LogicalTypeId::CHAR) &&
         !IsXml(type);
}

bool HasOwnText(const duckdb::LogicalType& type) {
  switch (type.id()) {
    case duckdb::LogicalTypeId::BIGINT:
      return RegKindOf(type) || IsTid(type);
    case duckdb::LogicalTypeId::UBIGINT:
      return IsPgLsn(type) || IsMacaddr(type) || IsMacaddr8(type);
    case duckdb::LogicalTypeId::DECIMAL:
      return IsMoney(type);
    default:
      return false;
  }
}

std::optional<duckdb::LogicalType> ValueTypeOf(
  const duckdb::LogicalType& type) {
  if (!duckdb::ValueTextColumn::HasText(type.id())) {
    return std::nullopt;
  }
  if (!type.IsNamed()) {
    return type;
  }
  if (HasOwnText(type)) {
    return std::nullopt;
  }
  return type.WithoutName();
}

class TextBuilder {
 public:
  explicit TextBuilder(SerializationContext& context) : _context{context} {}

  TextNodePtr Top(const duckdb::LogicalType& type, VarFormat format) {
    const auto value_type = ValueTypeOf(type);
    switch (format) {
      case VarFormat::Text:
        if (value_type) {
          return std::make_unique<ValueNode>(*value_type, "", '\0',
                                             std::nullopt);
        }
        return Inline(type, {}, "");
      case VarFormat::CopyText:
        return Inline(type, _context.copy_escaping, _context.copy_null);
      case VarFormat::CopyCsv:
      case VarFormat::CopyCsvQuoted: {
        if (_context.csv_quote == '\0') {
          return Inline(type, {}, _context.copy_null);
        }
        const bool force = format == VarFormat::CopyCsvQuoted;
        if (value_type) {
          return std::make_unique<ValueNode>(*value_type, _context.copy_null,
                                             '\0', force);
        }
        return std::make_unique<QuotedNode>(
          IsPlainString(type) ? nullptr : Inline(type, {}, ""),
          TextQuoting::Csv, TextEscaping{}, "", ',', _context.copy_null, force);
      }
      case VarFormat::Binary:
        break;
    }
    SDB_UNREACHABLE();
  }

 private:
  TextNodePtr Inline(const duckdb::LogicalType& type, const TextEscaping& level,
                     std::string null_text) {
    if (IsPlainString(type)) {
      return std::make_unique<QuotedNode>(nullptr, TextQuoting::None, level, "",
                                          ',', std::move(null_text));
    }
    if (const auto value_type = ValueTypeOf(type)) {
      return std::make_unique<ValueNode>(*value_type, std::move(null_text),
                                         level.Delimiter(), std::nullopt);
    }
    switch (type.id()) {
      using enum duckdb::LogicalTypeId;
      case SQLNULL:
        return std::make_unique<NullNode>(std::move(null_text));
      case ARRAY:
      case LIST:
      case MAP:
        return List(type, level, std::move(null_text));
      case TUPLE:
      case STRUCT:
        if (IsRange(type)) {
          return Range(type, level, std::move(null_text));
        }
        if (!IsInetOrCidr(type) && !IsTsquery(type) && !GeometricOf(type)) {
          return Record(type, level, std::move(null_text));
        }
        break;
      default:
        break;
    }
    if (level.Identity()) {
      return Leaf(type, std::move(null_text));
    }
    return std::make_unique<QuotedNode>(Leaf(type, ""), TextQuoting::None,
                                        level, "", ',', std::move(null_text));
  }

  TextNodePtr Element(const duckdb::LogicalType& type,
                      const TextEscaping& level, TextQuoting quoting,
                      char separator, std::string null_text) {
    auto content =
      quoting == TextQuoting::Array ? level.InArray() : level.InRecord();
    if (IsPlainString(type)) {
      return std::make_unique<QuotedNode>(nullptr, quoting, std::move(content),
                                          level.Quote(), separator,
                                          std::move(null_text));
    }
    if (const auto value_type = ValueTypeOf(type)) {
      return std::make_unique<ValueNode>(
        *value_type, std::move(null_text), level.Delimiter(), std::nullopt,
        NestedQuote{duckdb::TextQuotingSpecials(quoting, separator),
                    level.Quote()});
    }
    return std::make_unique<QuotedNode>(Inline(type, {}, ""), quoting,
                                        std::move(content), level.Quote(),
                                        separator, std::move(null_text));
  }

  TextNodePtr List(const duckdb::LogicalType& type, const TextEscaping& level,
                   std::string null_text) {
    const duckdb::idx_t array_size = type.id() == duckdb::LogicalTypeId::ARRAY
                                       ? duckdb::ArrayType::GetSize(type)
                                       : 0;
    const auto null_element = level.Escape("NULL");
    if (IsInt2vector(type) || IsOidvector(type)) {
      auto child = Inline(IsInt2vector(type) ? duckdb::LogicalType::SMALLINT
                                             : duckdb::LogicalType::BIGINT,
                          level, null_element);
      return std::make_unique<ListNode>(std::move(child), level, "", "", " ",
                                        std::move(null_text), array_size);
    }
    if (IsMultirange(type)) {
      auto child =
        Range(duckdb::ListOrArrayChildType(type), level, null_element);
      return std::make_unique<ListNode>(std::move(child), level, "{", "}", ",",
                                        std::move(null_text), array_size);
    }
    const auto* leaf = &duckdb::ListOrArrayChildType(type);
    while (IsInnerDimension(*leaf)) {
      leaf = &duckdb::ListOrArrayChildType(*leaf);
    }
    const char separator = ArrayDelimiter(*leaf);
    const auto& child_type = duckdb::ListOrArrayChildType(type);
    auto child = IsInnerDimension(child_type)
                   ? Inline(child_type, level, null_element)
                   : Element(child_type, level, TextQuoting::Array, separator,
                             null_element);
    return std::make_unique<ListNode>(std::move(child), level, "{", "}",
                                      std::string_view{&separator, 1},
                                      std::move(null_text), array_size);
  }

  TextNodePtr Record(const duckdb::LogicalType& type, const TextEscaping& level,
                     std::string null_text) {
    const auto& children = duckdb::StructType::GetChildTypes(type);
    std::vector<TextNodePtr> fields;
    fields.reserve(children.size());
    for (const auto& [_, child] : children) {
      fields.push_back(Element(child, level, TextQuoting::Record, ',', ""));
    }
    return std::make_unique<RecordNode>(
      std::move(fields), RecordNode::Syntax{.open = level.Escape("("),
                                            .separator = level.Escape(","),
                                            .close = level.Escape(")"),
                                            .null_text = std::move(null_text)});
  }

  TextNodePtr Range(const duckdb::LogicalType& type, const TextEscaping& level,
                    std::string null_text) {
    const auto& children = duckdb::StructType::GetChildTypes(type);
    const auto& bound = children[kRangeLowerChild].second;
    SDB_ASSERT(bound == children[kRangeUpperChild].second);
    return std::make_unique<RangeNode<RangeText>>(
      Element(bound, level, TextQuoting::Record, ',', ""),
      Element(bound, level, TextQuoting::Record, ',', ""),
      RangeText{level, std::move(null_text)});
  }

  template<typename Render>
  static TextNodePtr Exact(std::string null_text) {
    return std::make_unique<ExactNode<Render>>(std::move(null_text));
  }

  template<typename Render>
  static TextNodePtr Bounded(std::string null_text) {
    return std::make_unique<BoundedNode<Render>>(std::move(null_text));
  }

  template<typename Render>
  static TextNodePtr Appended(std::string null_text, AppendArgs args = {}) {
    return std::make_unique<AppendedNode<Render>>(std::move(null_text), args);
  }

  TextNodePtr Leaf(const duckdb::LogicalType& type, std::string null_text) {
    switch (type.id()) {
      using enum duckdb::LogicalTypeId;
      case CHAR:
      case VARCHAR:
        SDB_ASSERT(IsXml(type));
        return Appended<XmlRender>(std::move(null_text));
      case BLOB:
        if (_context.bytea_output == ByteaOutput::Hex) {
          return Exact<ByteaHexRender>(std::move(null_text));
        }
        return Exact<ByteaEscapeRender>(std::move(null_text));
      case GEOMETRY:
        return Exact<GeometryRender>(std::move(null_text));
      case ENUM:
        return irs::Resolve<duckdb::EnumTypes>(
          duckdb::EnumType::GetPhysicalType(type), [&]<typename Index> {
            return Exact<EnumRender<Index>>(std::move(null_text));
          });
      case BIT:
        return Exact<BitRender>(std::move(null_text));
      case BIGNUM:
        return Appended<BignumRender>(std::move(null_text));
      case TYPE:
        return Appended<TypeRender>(std::move(null_text));
      case BIGINT:
        if (const auto kind = RegKindOf(type)) {
          AttachSession();
          return Appended<RegRender>(std::move(null_text), {.reg = *kind});
        }
        if (IsTid(type)) {
          return Bounded<TidRender>(std::move(null_text));
        }
        break;
      case DECIMAL:
        if (IsMoney(type)) {
          return Bounded<MoneyRender>(std::move(null_text));
        }
        break;
      case UBIGINT:
        if (IsPgLsn(type)) {
          return Bounded<LsnRender>(std::move(null_text));
        }
        if (IsMacaddr(type)) {
          return Bounded<MacRender<false>>(std::move(null_text));
        }
        if (IsMacaddr8(type)) {
          return Bounded<MacRender<true>>(std::move(null_text));
        }
        break;
      case TUPLE:
      case STRUCT:
        if (IsInet(type)) {
          return Bounded<InetRender<false>>(std::move(null_text));
        }
        if (IsCidr(type)) {
          return Bounded<InetRender<true>>(std::move(null_text));
        }
        if (IsTsquery(type)) {
          return Appended<TsqueryRender>(std::move(null_text));
        }
        if (const auto geometric = GeometricOf(type)) {
          return Appended<GeometricRender>(
            std::move(null_text), {.geometric = GeometricTextOf(
                                     *geometric, _context.extra_float_digits)});
        }
        break;
      default:
        break;
    }
    ThrowUnsupportedType(type);
  }

  void AttachSession() {
    auto& caches = Caches(_context);
    if (!caches.reg_texts) {
      caches.reg_texts.emplace(*_context.client, nullptr);
    }
  }

  SerializationContext& _context;
};

class BinaryBuilder {
 public:
  static TextNodePtr Top(const duckdb::LogicalType& type,
                         const RemoteType* remote) {
    return Value({type, remote, false});
  }

 private:
  struct Source {
    const duckdb::LogicalType& type;
    const RemoteType* remote;
    bool in_record;
  };

  static TextNodePtr Value(const Source& source) {
    if (source.type.id() == duckdb::LogicalTypeId::SQLNULL) {
      return std::make_unique<NullNode>("");
    }
    if (IsArrayDimension(source.type)) {
      return Array(source);
    }
    return VisitBinCore(source.type, [&]<typename Core, uint64_t> {
      return Make(Core{}, source);
    });
  }

  static TextNodePtr Array(const Source& source) {
    const auto* element = &duckdb::ListOrArrayChildType(source.type);
    const auto* remote = RemoteChild(source.remote, 0);
    uint32_t dimensions = 1;
    while (IsInnerDimension(*element)) {
      element = &duckdb::ListOrArrayChildType(*element);
      remote = RemoteChild(remote, 0);
      ++dimensions;
    }
    return VisitBinCore(
      *element, [&]<typename Core, uint64_t Oid> -> TextNodePtr {
        const Source leaf{*element, remote, source.in_record};
        if constexpr (std::is_same_v<Core, NoCore>) {
          return Make(Core{}, leaf);
        } else {
          const auto oid = Oid == kDynamicOid ? Type2Oid(*element) : Oid;
          return Leaves<Core>(
            {.oid = RemoteOid(remote, WireOid(oid)), .dimensions = dimensions},
            leaf);
        }
      });
  }

  template<typename Core>
  static TextNodePtr Leaves(ArrayLayout layout, const Source& leaf) {
    if constexpr (SizedCore<Core>) {
      return std::make_unique<ArrayNode<SizedLeaves<Core>>>(
        layout, SizedLeaves<Core>{});
    } else {
      return std::make_unique<ArrayNode<ColumnLeaves>>(
        layout, ColumnLeaves{Value(leaf)});
    }
  }

  template<typename Render>
  static TextNodePtr Appended() {
    return std::make_unique<AppendedNode<Render>>("", AppendArgs{});
  }

  static std::string Int32(size_t value) {
    std::string bytes(sizeof(uint32_t), '\0');
    absl::big_endian::Store32(bytes.data(), static_cast<uint32_t>(value));
    return bytes;
  }

  template<typename Core>
    requires SizedCore<Core>
  static TextNodePtr Make(Core, const Source&) {
    return std::make_unique<SizedNode<Core>>();
  }

  static TextNodePtr Make(StringBinCore, const Source&) {
    return std::make_unique<QuotedNode>(nullptr, TextQuoting::None,
                                        TextEscaping{}, "", ',', "");
  }

  template<typename Index>
  static TextNodePtr Make(EnumBinCore<Index>, const Source&) {
    return std::make_unique<ExactNode<EnumRender<Index>>>("");
  }

  static TextNodePtr Make(BitBinCore, const Source&) {
    return std::make_unique<ExactNode<BitBinaryRender>>("");
  }

  static TextNodePtr Make(XmlBinCore, const Source&) {
    return Appended<XmlRender>();
  }

  static TextNodePtr Make(TypeBinCore, const Source&) {
    return Appended<TypeRender>();
  }

  static TextNodePtr Make(BignumBinCore, const Source&) {
    return Appended<BignumBinaryRender>();
  }

  static TextNodePtr Make(TsqueryBinCore, const Source&) {
    return Appended<TsqueryRender>();
  }

  template<Geometric kKind>
  static TextNodePtr Make(GeometricBinCore<kKind>, const Source&) {
    return Appended<GeometricBinaryRender<kKind>>();
  }

  static TextNodePtr Make(ArrayBinCore, const Source& source) {
    return Array(source);
  }

  template<typename Core, uint64_t Oid>
  static TextNodePtr Make(VectorArrayCore<Core, Oid>, const Source& source) {
    return Leaves<Core>({.head = ArrayHead::Vector, .oid = WireOid(Oid)},
                        source);
  }

  static TextNodePtr Make(RangeBinCore, const Source& source) {
    const auto& children = duckdb::StructType::GetChildTypes(source.type);
    const Source bound{children[kRangeLowerChild].second, nullptr, false};
    return std::make_unique<RangeNode<RangeBinary>>(Value(bound), Value(bound),
                                                    RangeBinary{});
  }

  static TextNodePtr Make(MultirangeBinCore, const Source& source) {
    const Source range{duckdb::ListOrArrayChildType(source.type), nullptr,
                       false};
    return Leaves<RangeBinCore>({.head = ArrayHead::Multirange}, range);
  }

  static TextNodePtr Make(RecordBinCore, const Source& source) {
    // PG record binary format: int32 nfields; for each field { int32 OID,
    // int32 length (-1 for NULL) followed by length bytes }.
    const auto& children = duckdb::StructType::GetChildTypes(source.type);
    std::vector<TextNodePtr> fields;
    fields.reserve(children.size());
    RecordNode::Syntax syntax{.open = Int32(children.size()), .framed = true};
    syntax.prefixes.reserve(children.size());
    for (size_t i = 0; i < children.size(); ++i) {
      const auto& type = children[i].second;
      const auto* const remote = RemoteChild(source.remote, i);
      fields.push_back(Value({type, remote, true}));
      syntax.prefixes.push_back(
        Int32(RemoteOid(remote, WireOid(Type2Oid(type)))));
    }
    return std::make_unique<RecordNode>(std::move(fields), std::move(syntax));
  }

  static TextNodePtr Make(NoCore, const Source& source) {
    if (!source.in_record) {
      ThrowUnsupportedType(source.type);
    }
    return std::make_unique<UnsupportedNode>(source.type);
  }
};

}  // namespace

void ThrowMessageTooLarge() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                  ERR_MSG("row exceeds maximum allowed message length (",
                          kMaxMessageSize, " bytes)"));
}

void ThrowTooManyColumns(size_t columns, size_t limit) {
  THROW_SQL_ERROR(
    ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
    ERR_MSG("row exceeds maximum allowed number of columns (", limit, ")"),
    ERR_DETAIL("The row has ", columns, " columns."));
}

void ThrowTooManyParameters(size_t parameters, size_t limit) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                  ERR_MSG("statement exceeds maximum allowed number of "
                          "parameters (",
                          limit, ")"),
                  ERR_DETAIL("The statement has ", parameters, " parameters."));
}

void ByteaOutHex(char* buf, std::string_view value) {
  duckdb::Blob::ToHex(value, buf);
}

size_t ByteaOutEscapeLength(std::string_view value, ByteaEscape form) {
  return duckdb::EscapedSize(value, SpecialsOf(form), [](char c) {
    return c == '\\' ? size_t{1} : size_t{3};
  });
}

char* ByteaOutEscape(char* out, std::string_view value, ByteaEscape form) {
  return duckdb::WriteEscaped(
    out, value, SpecialsOf(form), [](char* to, char c) {
      to[0] = '\\';
      if (c == '\\') {
        to[1] = '\\';
        return to + 2;
      }
      const auto byte = static_cast<unsigned char>(c);
      to[1] = static_cast<char>('0' + (byte >> 6));
      to[2] = static_cast<char>('0' + ((byte >> 3) & 07));
      to[3] = static_cast<char>('0' + (byte & 07));
      return to + 4;
    });
}

OutputSettings ReadOutputSettings(duckdb::ClientContext& client) {
  return {
    .tz_zone = client.TimeZone(),
    .extra_float_digits =
      duckdb::Settings::Get<"extra_float_digits", int8_t>(client),
    .bytea_output = duckdb::Settings::Get<"bytea_output", ByteaOutput>(client),
  };
}

void FillContext(duckdb::ClientContext& client, SerializationContext& context,
                 const OutputSettings& settings) {
  context.extra_float_digits = settings.extra_float_digits;
  context.bytea_output = settings.bytea_output;
  context.tz_zone = settings.tz_zone;
  context.client = &client;
  context.caches.reset();
}

void FillContext(duckdb::ClientContext& client, SerializationContext& context) {
  FillContext(client, context, ReadOutputSettings(client));
}

void RenderText(SerializationContext& context, const duckdb::DataChunk& input,
                duckdb::DataChunk& output) {
  const auto rows = input.size();
  const auto columns = input.ColumnCount();
  const std::vector formats(columns, VarFormat::Text);
  ChunkSerializer serializer{input.GetTypes(), formats, context};
  duckdb::message::Buffer buffer{4 << 10, 1 << 20};
  serializer.Write(buffer, context, input, 0, rows, {});
  std::string bytes;
  for (const auto piece : buffer.Written()) {
    bytes.append(reinterpret_cast<const char*>(piece.data()), piece.size());
  }
  const auto* at = bytes.data();
  for (duckdb::idx_t row = 0; row != rows; ++row) {
    for (duckdb::idx_t column = 0; column != columns; ++column) {
      const auto size = static_cast<int32_t>(absl::big_endian::Load32(at));
      at += sizeof(int32_t);
      auto& text = output.data[column];
      if (size < 0) {
        duckdb::FlatVector::SetNull(text, row, true);
        continue;
      }
      duckdb::FlatVector::GetDataMutable<duckdb::string_t>(text)[row] =
        duckdb::StringVector::AddString(text, at, static_cast<size_t>(size));
      at += size;
    }
  }
  output.SetChildCardinality(rows);
}

void SetCopyText(SerializationContext& context, std::string delim,
                 std::string null_str, std::string new_line, char comment) {
  context.copy_escaping =
    duckdb::TextEscaping{delim[0] == '"' || comment == '"' ? "\\\"" : "\"", 2,
                         delim[0], true, comment};
  context.copy_delim = std::move(delim);
  context.copy_null = std::move(null_str);
  context.copy_newline = std::move(new_line);
}

void SerializeCopyTextHeader(SerializationContext& context,
                             std::span<const duckdb::Identifier> names) {
  auto& writer = *context.writer;
  const auto& escaping = context.copy_escaping;
  bool first = true;
  for (const auto& name : names) {
    if (!std::exchange(first, false)) {
      writer.Write(context.copy_delim);
    }
    const std::string_view text = name.GetIdentifierName();
    const auto size = escaping.Size(text);
    CheckMessageSize(writer.Written() + size);
    writer.Write(size, [&](uint8_t* out) {
      auto* begin = reinterpret_cast<char*>(out);
      return static_cast<size_t>(escaping.Write(begin, text) - begin);
    });
  }
  writer.Write(context.copy_newline);
}

void SetCopyCsv(SerializationContext& context, std::string delim, char quote,
                char escape, std::string null_str, std::string new_line,
                bool single_column, char comment) {
  context.copy_escaping = {};
  context.csv_specials = duckdb::CsvWriteSpecials(delim[0], quote, comment);
  context.copy_delim = std::move(delim);
  context.copy_null = std::move(null_str);
  context.copy_newline = std::move(new_line);
  context.csv_quote = quote;
  context.csv_escape = escape;
  context.csv_single_column = single_column;
}

void SerializeCopyCsvHeader(SerializationContext& context,
                            std::span<const duckdb::Identifier> names) {
  auto& writer = *context.writer;
  const auto quoting = CsvQuotingOf(context, false);
  bool first = true;
  for (const auto& name : names) {
    if (!std::exchange(first, false)) {
      writer.Write(context.copy_delim);
    }
    const std::string_view text = name.GetIdentifierName();
    uint32_t size = 0;
    const auto quoted =
      duckdb::CsvClassify(quoting, *quoting.specials, text, size);
    writer.Write(size, [&](uint8_t* out) {
      auto* begin = reinterpret_cast<char*>(out);
      return static_cast<size_t>(
        duckdb::CsvWriteClassified(quoting, begin, text, quoted) - begin);
    });
  }
  writer.Write(context.copy_newline);
}

ChunkSerializer::ChunkSerializer(std::span<const duckdb::LogicalType> types,
                                 std::span<const VarFormat> formats,
                                 SerializationContext& context,
                                 std::span<const RemoteType> remote) {
  SDB_ASSERT(types.size() == formats.size());
  SDB_ASSERT(remote.empty() || remote.size() == types.size());
  _nodes.reserve(types.size());
  _framed.reserve(types.size());
  TextBuilder builder{context};
  for (size_t column = 0; column < types.size(); ++column) {
    const auto type = types[column].Base();
    const auto format = formats[column];
    _nodes.push_back(
      format == VarFormat::Binary
        ? BinaryBuilder::Top(type, remote.empty() ? nullptr : &remote[column])
        : builder.Top(type, format));
    _framed.push_back(format == VarFormat::Binary || format == VarFormat::Text);
  }
  _text.resize(types.size());
}

ChunkSerializer::~ChunkSerializer() = default;

void ChunkSerializer::Write(duckdb::message::Buffer& out,
                            SerializationContext& context,
                            const duckdb::DataChunk& chunk, duckdb::idx_t begin,
                            duckdb::idx_t end, const RowShape& shape) {
  if (begin >= end) {
    return;
  }
  const auto columns = _nodes.size();
  SDB_ASSERT(chunk.ColumnCount() == columns);
  auto& decoded = context.decoded;
  decoded.resize(columns);
  _selected.clear();
  for (size_t column = 0; column < columns; ++column) {
    const auto& vector = chunk.data[column];
    auto selected = duckdb::ListVector::SelectUsedElements(vector, begin, end);
    duckdb::Vector::RecursiveToUnifiedFormat(selected ? *selected : vector,
                                             decoded[column]);
    if (selected) {
      _selected.push_back(std::move(*selected));
    }
  }
  for (size_t column = 0; column < columns; ++column) {
    auto& text = _text[column];
    text = _nodes[column]->Bind(decoded[column], context);
    text.framed = _framed[column] ? &decoded[column].unified : nullptr;
  }
  const duckdb::TextRowShape text_shape{
    .tag = shape.tag,
    .field_count = shape.field_count,
    .delimiter = shape.delimited ? std::string_view{context.copy_delim}
                                 : std::string_view{},
    .first = shape.first,
    .before = shape.before,
    .after = shape.after,
  };
  const auto count = static_cast<size_t>(end - begin);
  _rows.Measure(_text, begin, count, text_shape);
  if (shape.tag != '\0') {
    for (size_t row = 0; row < count; ++row) {
      CheckMessageSize(_rows.RowSize(row) - 1);
    }
  }
  const size_t header = shape.group_tag != '\0' ? kFrameHeader : 0;
  for (size_t first = 0; first < count;) {
    duckdb::message::Writer writer{out};
    const auto room = writer.Room();
    const auto budget = room < kMinRowGroupBytes
                          ? kMaxRowGroupBytes
                          : std::min(room, kMaxRowGroupBytes);
    auto last = first + 1;
    auto total = header + _rows.RowSize(first);
    for (; last < count && total + _rows.RowSize(last) <= budget; ++last) {
      total += _rows.RowSize(last);
    }
    if (header != 0) {
      CheckMessageSize(total - kFrameTag);
    }
    writer.Write(total, [&](uint8_t* base) {
      if (header != 0) {
        base[0] = static_cast<uint8_t>(shape.group_tag);
        absl::big_endian::Store32(base + kFrameTag,
                                  static_cast<uint32_t>(total - kFrameTag));
      }
      return header + _rows.Write(_text, text_shape, first, last,
                                  reinterpret_cast<char*>(base) + header);
    });
    writer.Commit(false);
    first = last;
  }
}

}  // namespace irs::pg
