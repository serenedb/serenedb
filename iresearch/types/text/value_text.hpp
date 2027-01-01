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

#pragma once

#include <algorithm>
#include <charconv>
#include <cmath>
#include <cstring>
#include <limits>
#include <string_view>
#include <type_traits>

#include "iresearch/types/date.hpp"
#include "iresearch/types/datetime.hpp"
#include "iresearch/types/hugeint.hpp"
#include "iresearch/types/interval.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/form.hpp"
#include "iresearch/types/text/number.hpp"
#include "iresearch/types/text/timestamp.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/datetime/timestamp_tz_zone.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/rows.hpp"

namespace duckdb {

inline bool PostgresFloatShortest(int8_t extra_float_digits) {
  return extra_float_digits > 0;
}

template<typename T>
inline int PostgresFloatDigits(int8_t extra_float_digits) {
  return std::max<int>(0,
                       std::numeric_limits<T>::digits10 + extra_float_digits);
}

template<typename T>
inline char* WritePostgresFloatDigits(T value, int digits, char* out) {
  if (std::isnan(value) || std::isinf(value)) {
    return NumberText::WriteFloat<NumberText::Postgres>(value, out);
  }
  return std::to_chars(out, out + NumberText::SLACK, value,
                       std::chars_format::general, digits)
    .ptr;
}

}  // namespace duckdb
namespace duckdb::value_text {

template<typename FORM>
inline constexpr bool IS_POSTGRES = std::is_same_v<FORM, TextForm::Postgres>;
template<typename FORM>
inline constexpr bool IS_JSON = std::is_same_v<FORM, TextForm::Json>;
template<typename FORM>
using TextOf =
  std::conditional_t<IS_POSTGRES<FORM>, TextForm::Postgres, TextForm::DuckDB>;

struct State {
  const TimestampTzZone* zone = nullptr;
  int digits = 0;
  uint8_t scale = 0;
  NumberText::IntegerChoice choice{false, true};
};

template<typename V>
struct Unprepared {
  using Value = V;
  static void Prepare(State&, const V*, const VectorRows&, idx_t, idx_t) {}
};

template<typename FORM>
struct BooleanText : Unprepared<bool> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = IS_POSTGRES<FORM> ? 1 : 5;
  IRS_FORCE_INLINE static uint32_t Size(const State&, bool value) {
    if constexpr (IS_POSTGRES<FORM>) {
      return 1;
    } else {
      return value ? 4 : 5;
    }
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, bool value) IRS_FORCE_INLINE {
      if constexpr (IS_POSTGRES<FORM>) {
        *out = value ? 't' : 'f';
        return out + 1;
      } else {
        if (value) {
          memcpy(out, "true", 4);
          return out + 4;
        }
        memcpy(out, "false", 5);
        return out + 5;
      }
    });
  }
};

template<typename T>
void ChooseWriter(State& state, const T* values, const VectorRows& rows,
                  idx_t begin, idx_t count) {
  state.choice = NumberText::ChooseIntegers<T>(count, [&](idx_t row) {
    const auto idx = rows.Index(begin + row);
    return rows.Valid(idx) ? values[idx] : T();
  });
}

template<typename T>
struct IntegerText {
  using Value = T;
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = 20;
  static void Prepare(State& state, const T* values, const VectorRows& rows,
                      idx_t begin, idx_t count) {
    ChooseWriter<T>(state, values, rows, begin, count);
  }
  IRS_FORCE_INLINE static uint32_t Size(const State&, T value) {
    uint32_t negative = 0;
    if constexpr (std::is_signed_v<T>) {
      negative = value < 0;
    }
    return negative + NumberText::Digits(NumberText::Magnitude(value));
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    NumberText::WithIntegers<T>(state.choice, [&](auto arch) IRS_FORCE_INLINE {
      using ARCH = decltype(arch);
      fn([](char* out, T value) IRS_FORCE_INLINE {
        if constexpr (std::is_signed_v<T> && !ARCH::NON_NEGATIVE) {
          *out = '-';
          out += value < 0;
        }
        const auto magnitude = NumberText::Magnitude(value);
        return ARCH::WriteUnsignedExact(magnitude,
                                        NumberText::Digits(magnitude), out);
      });
    });
  }
};

template<typename T>
struct DecimalText {
  using Value = T;
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = 21;
  static void Prepare(State& state, const T* values, const VectorRows& rows,
                      idx_t begin, idx_t count) {
    ChooseWriter<T>(state, values, rows, begin, count);
  }
  IRS_FORCE_INLINE static uint32_t Size(const State& state, T value) {
    return NumberText::DecimalSize(value, state.scale);
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    const uint8_t scale = state.scale;
    NumberText::WithIntegers<T>(state.choice, [&](auto arch) IRS_FORCE_INLINE {
      using ARCH = decltype(arch);
      fn([scale](char* out, T value) IRS_FORCE_INLINE {
        return NumberText::WriteDecimalWith<ARCH>(value, scale, out);
      });
    });
  }
};

template<typename T>
struct HugeText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, const T& value) {
      if constexpr (std::is_same_v<T, uhugeint_t>) {
        return NumberText::WriteUnsigned(value, out);
      } else {
        return NumberText::WriteSigned(value, out);
      }
    });
  }
};

struct HugeDecimalText : Unprepared<hugeint_t> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    const uint8_t scale = state.scale;
    fn([=](char* out, const hugeint_t& value) {
      return NumberText::WriteDecimal(value, scale, out);
    });
  }
};

template<typename FORM, typename T>
struct FloatText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, T value) IRS_FORCE_INLINE {
      if constexpr (IS_POSTGRES<FORM>) {
        return NumberText::WriteFloat<NumberText::Postgres>(value, out);
      } else if constexpr (IS_JSON<FORM>) {
        return NumberText::WriteFloat<NumberText::Json>(value, out);
      } else {
        return NumberText::WriteFloat<NumberText::DuckDB>(value, out);
      }
    });
  }
};

template<typename T>
struct ReducedFloatText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    const int digits = state.digits;
    fn([digits](char* out, T value) {
      return WritePostgresFloatDigits(value, digits, out);
    });
  }
};

template<typename FORM>
char* WriteDate(date_t date, char* out) {
  if constexpr (IS_POSTGRES<FORM>) {
    return WritePostgresDate(date, out);
  } else {
    return out + DateToStringCast::Write(date, out);
  }
}

template<typename FORM>
IRS_NO_INLINE uint32_t RareDateSize(date_t date) {
  char buffer[DateToStringCast::MAX_LENGTH + 8];
  return static_cast<uint32_t>(WriteDate<FORM>(date, buffer) - buffer);
}

template<typename FORM>
struct DateText : Unprepared<date_t> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = DateToStringCast::MAX_LENGTH;
  IRS_FORCE_INLINE static uint32_t Size(const State&, date_t value) {
    if (value.days >= CIVIL_FOUR_DIGIT_MIN_DAYS &&
        value.days <= CIVIL_FOUR_DIGIT_MAX_DAYS) {
      return 10;
    }
    return RareDateSize<FORM>(value);
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, date_t value)
         IRS_FORCE_INLINE { return WriteDate<FORM>(value, out); });
  }
};

template<typename T>
struct TimeText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TimeToStringCast::MAX_LENGTH;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, T value) {
      return out + TimeToStringCast::Write(value, out);
    });
  }
};

struct TimeTzText : Unprepared<dtime_tz_t> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TimeTzToStringCast::MAX_LENGTH;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, dtime_tz_t value) {
      return out + TimeTzToStringCast::Write(value, out);
    });
  }
};

template<typename FORM, typename T>
struct TimestampText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TimestampToStringCast::MAX_LENGTH;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, T value) {
      if constexpr (std::is_same_v<T, timestamp_sec_t> ||
                    std::is_same_v<T, timestamp_ms_t>) {
        const auto micros = Cast::Operation<T, timestamp_t>(value);
        if constexpr (IS_POSTGRES<FORM>) {
          return WritePostgresTimestamp(micros, out);
        } else {
          return out + TimestampToStringCast::Write(micros, out);
        }
      } else if constexpr (IS_POSTGRES<FORM> &&
                           std::is_same_v<T, timestamp_t>) {
        return WritePostgresTimestamp(value, out);
      } else {
        return out + TimestampToStringCast::Write(value, out);
      }
    });
  }
};

template<typename FORM, typename T>
struct TimestampTzText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TIMESTAMP_TZ_TEXT_MAX;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    const auto zone = state.zone;
    fn([zone](char* out, T value) {
      if constexpr (IS_POSTGRES<FORM> && std::is_same_v<T, timestamp_tz_t>) {
        return WritePostgresTimestampTz(value, zone, out);
      } else {
        return WriteDuckDBTimestampTz(value, zone, out);
      }
    });
  }
};

struct IntervalText : Unprepared<interval_t> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = IntervalToStringCast::MAX_LENGTH;
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, interval_t value) {
      return out + IntervalToStringCast::Format(value, out);
    });
  }
};

struct UuidText : Unprepared<hugeint_t> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = UUID::STRING_SIZE;
  IRS_FORCE_INLINE static uint32_t Size(const State&, const hugeint_t&) {
    return UUID::STRING_SIZE;
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State&, FN&& fn) {
    fn([](char* out, const hugeint_t& value) IRS_FORCE_INLINE {
      BaseUUID::ToString(value, out);
      return out + UUID::STRING_SIZE;
    });
  }
};

template<typename CORE>
struct JsonQuoted {
  using Value = CORE::Value;
  static constexpr bool EXACT = CORE::EXACT;
  static constexpr idx_t MAX_BYTES = CORE::MAX_BYTES + 2;
  static void Prepare(State& state, const Value* values, const VectorRows& rows,
                      idx_t begin, idx_t count) {
    CORE::Prepare(state, values, rows, begin, count);
  }
  IRS_FORCE_INLINE static uint32_t Size(const State& state,
                                        const Value& value) {
    return CORE::Size(state, value) + 2;
  }
  template<typename FN>
  IRS_FORCE_INLINE static void With(const State& state, FN&& fn) {
    CORE::With(state, [&](auto write) IRS_FORCE_INLINE {
      fn([write](char* out, const Value& value) IRS_FORCE_INLINE {
        *out = '"';
        out = write(out + 1, value);
        *out = '"';
        return out + 1;
      });
    });
  }
};

template<typename FORM, typename CORE>
using InForm = std::conditional_t<IS_JSON<FORM>, JsonQuoted<CORE>, CORE>;

template<typename FORM, typename T, typename FN>
auto VisitFloat(int8_t extra_float_digits, State& state, FN&& fn) {
  if constexpr (IS_POSTGRES<FORM>) {
    if (!PostgresFloatShortest(extra_float_digits)) {
      state.digits = PostgresFloatDigits<T>(extra_float_digits);
      return fn.template operator()<ReducedFloatText<T>>();
    }
  }
  return fn.template operator()<FloatText<FORM, T>>();
}

template<typename FORM, typename FN>
auto Visit(const LogicalType& type, int8_t extra_float_digits, State& state,
           FN&& fn) {
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return fn.template operator()<BooleanText<TextOf<FORM>>>();
    case LogicalTypeId::TINYINT:
      return fn.template operator()<IntegerText<int8_t>>();
    case LogicalTypeId::SMALLINT:
      return fn.template operator()<IntegerText<int16_t>>();
    case LogicalTypeId::INTEGER:
      return fn.template operator()<IntegerText<int32_t>>();
    case LogicalTypeId::BIGINT:
      return fn.template operator()<IntegerText<int64_t>>();
    case LogicalTypeId::UTINYINT:
      return fn.template operator()<IntegerText<uint8_t>>();
    case LogicalTypeId::USMALLINT:
      return fn.template operator()<IntegerText<uint16_t>>();
    case LogicalTypeId::UINTEGER:
      return fn.template operator()<IntegerText<uint32_t>>();
    case LogicalTypeId::UBIGINT:
      return fn.template operator()<IntegerText<uint64_t>>();
    case LogicalTypeId::HUGEINT:
      return fn.template operator()<HugeText<hugeint_t>>();
    case LogicalTypeId::UHUGEINT:
      return fn.template operator()<HugeText<uhugeint_t>>();
    case LogicalTypeId::DECIMAL:
      state.scale = DecimalType::GetScale(type);
      return irs::Resolve<DecimalTypes>(type.InternalType(), [&]<typename T> {
        if constexpr (std::is_same_v<T, hugeint_t>) {
          return fn.template operator()<HugeDecimalText>();
        } else {
          return fn.template operator()<DecimalText<T>>();
        }
      });
    case LogicalTypeId::FLOAT:
      return VisitFloat<FORM, float>(extra_float_digits, state, fn);
    case LogicalTypeId::DOUBLE:
      return VisitFloat<FORM, double>(extra_float_digits, state, fn);
    case LogicalTypeId::DATE:
      return fn.template operator()<InForm<FORM, DateText<TextOf<FORM>>>>();
    case LogicalTypeId::TIME:
      return fn.template operator()<InForm<FORM, TimeText<dtime_t>>>();
    case LogicalTypeId::TIME_NS:
      return fn.template operator()<InForm<FORM, TimeText<dtime_ns_t>>>();
    case LogicalTypeId::TIME_TZ:
      return fn.template operator()<InForm<FORM, TimeTzText>>();
    case LogicalTypeId::TIMESTAMP:
      return fn
        .template operator()<InForm<FORM, TimestampText<FORM, timestamp_t>>>();
    case LogicalTypeId::TIMESTAMP_NS:
      return fn.template
      operator()<InForm<FORM, TimestampText<FORM, timestamp_ns_t>>>();
    case LogicalTypeId::TIMESTAMP_SEC:
      return fn.template
      operator()<InForm<FORM, TimestampText<FORM, timestamp_sec_t>>>();
    case LogicalTypeId::TIMESTAMP_TZ:
      return fn.template
      operator()<InForm<FORM, TimestampTzText<FORM, timestamp_tz_t>>>();
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return fn.template
      operator()<InForm<FORM, TimestampTzText<FORM, timestamp_tz_ns_t>>>();
    case LogicalTypeId::TIMESTAMP_MS:
      return fn.template
      operator()<InForm<FORM, TimestampText<FORM, timestamp_ms_t>>>();
    case LogicalTypeId::INTERVAL:
      return fn.template operator()<InForm<FORM, IntervalText>>();
    case LogicalTypeId::UUID:
      return fn.template operator()<InForm<FORM, UuidText>>();
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("no text writer for type ", type.ToString()));
  }
}

template<typename FORM>
constexpr std::string_view Alphabet(LogicalTypeId id) {
  switch (id) {
    case LogicalTypeId::BOOLEAN:
      return IS_POSTGRES<FORM> ? "tf" : "truefals";
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UHUGEINT:
      return "-0123456789";
    case LogicalTypeId::DECIMAL:
      return IS_JSON<FORM> ? "-+.0123456789e" : "-.0123456789";
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
      return std::is_same_v<FORM, TextForm::DuckDB> ? "-+.0123456789enaif"
                                                    : "-+.0123456789eNaInfity";
    case LogicalTypeId::DATE:
      return "-0123456789infty (BC)";
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_NS:
      return ":.0123456789";
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
      return "-:. 0123456789infty(BC)";
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIMESTAMP_TZ_NS:
      return "-+:. 0123456789infty(BC)";
    case LogicalTypeId::TIME_TZ:
      return "-+:.0123456789";
    case LogicalTypeId::INTERVAL:
      return "-+:. 0123456789yearsmonthdy";
    case LogicalTypeId::UUID:
      return "-0123456789abcdef";
    default:
      return {};
  }
}

inline void WriteAffix(char** cursors, idx_t rows, std::string_view text) {
  switch (text.size()) {
    case 0:
      return;
    case 1: {
      const char byte = text[0];
      for (idx_t i = 0; i < rows; i++) {
        *cursors[i]++ = byte;
      }
      return;
    }
    case 2: {
      char pair[2];
      memcpy(pair, text.data(), 2);
      for (idx_t i = 0; i < rows; i++) {
        memcpy(cursors[i], pair, 2);
        cursors[i] += 2;
      }
      return;
    }
    case 4: {
      char four[4];
      memcpy(four, text.data(), 4);
      for (idx_t i = 0; i < rows; i++) {
        memcpy(cursors[i], four, 4);
        cursors[i] += 4;
      }
      return;
    }
    default:
      for (idx_t i = 0; i < rows; i++) {
        memcpy(cursors[i], text.data(), text.size());
        cursors[i] += text.size();
      }
  }
}

}  // namespace duckdb::value_text
