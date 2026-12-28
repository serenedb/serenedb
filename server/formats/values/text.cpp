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

#include "server/formats/values/text.hpp"

#include <charconv>
#include <cmath>
#include <cstring>
#include <utility>

#include "iresearch/types/cast/default.hpp"
#include "iresearch/types/date.hpp"
#include "iresearch/types/decimal.hpp"
#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/civil_date.hpp"
#include "iresearch/types/text/decimal.hpp"
#include "iresearch/types/text/to_string.hpp"
#include "iresearch/types/time.hpp"
#include "iresearch/types/timestamp.hpp"
#include "iresearch/types/uuid.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "server/formats/csv/encoder.hpp"

namespace duckdb {
namespace {

template<typename FORM>
constexpr bool IS_POSTGRES = std::is_same<FORM, TextForm::Postgres>::value;
template<typename FORM>
constexpr bool IS_JSON = std::is_same<FORM, TextForm::Json>::value;
template<typename FORM>
using TextOf = typename std::conditional<IS_POSTGRES<FORM>, TextForm::Postgres,
                                         TextForm::DuckDB>::type;

template<typename V>
struct Unprepared {
  using Value = V;
  static void Prepare(ValueTextState&, const V*, const VectorRows&, idx_t,
                      idx_t) {}
};

template<typename FORM>
struct BooleanText : Unprepared<bool> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = IS_POSTGRES<FORM> ? 1 : 5;
  static uint32_t Size(const ValueTextState&, bool value) {
    if constexpr (IS_POSTGRES<FORM>) {
      return 1;
    } else {
      return value ? 4 : 5;
    }
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, bool value) __attribute__((always_inline)) {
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
void ChooseWriter(ValueTextState& state, const T* values,
                  const VectorRows& rows, idx_t begin, idx_t count) {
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
  static void Prepare(ValueTextState& state, const T* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    ChooseWriter<T>(state, values, rows, begin, count);
  }
  static uint32_t Size(const ValueTextState&, T value) {
    uint32_t negative = 0;
    if constexpr (std::is_signed<T>::value) {
      negative = value < 0;
    }
    return negative + NumberText::Digits(NumberText::Magnitude(value));
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    NumberText::WithIntegers<T>(
      state.choice, [&](auto arch) __attribute__((always_inline)) {
        using ARCH = decltype(arch);
        fn([](char* out, T value) __attribute__((always_inline)) {
          if constexpr (std::is_signed<T>::value && !ARCH::NON_NEGATIVE) {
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
  static void Prepare(ValueTextState& state, const T* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    ChooseWriter<T>(state, values, rows, begin, count);
  }
  static uint32_t Size(const ValueTextState& state, T value) {
    return NumberText::DecimalSize(value, state.scale);
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const uint8_t scale = state.scale;
    NumberText::WithIntegers<T>(
      state.choice, [&](auto arch) __attribute__((always_inline)) {
        using ARCH = decltype(arch);
        fn([scale](char* out, T value) __attribute__((always_inline)) {
          return NumberText::WriteDecimalWith<ARCH>(value, scale, out);
        });
      });
  }
};

template<typename T>
struct JsonDecimalText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    fn(JsonDecimalWriter<T>{state.width, state.scale});
  }
};

template<typename T>
struct HugeText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, const T& value) {
      if constexpr (std::is_same<T, uhugeint_t>::value) {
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
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const uint8_t width = state.width;
    const uint8_t scale = state.scale;
    fn([=](char* out, const hugeint_t& value) {
      return NumberText::WriteDecimal<hugeint_t>(value, width, scale, out);
    });
  }
};

template<typename FORM, typename T>
struct FloatText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = NumberText::SLACK;
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, T value) __attribute__((always_inline)) {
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
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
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
struct DateText : Unprepared<date_t> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = DateToStringCast::MAX_LENGTH;
  static uint32_t Size(const ValueTextState&, date_t value) {
    if (value.days >= CIVIL_FOUR_DIGIT_MIN_DAYS &&
        value.days <= CIVIL_FOUR_DIGIT_MAX_DAYS) {
      return 10;
    }
    char buffer[MAX_BYTES + 8];
    return static_cast<uint32_t>(WriteDate<FORM>(value, buffer) - buffer);
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, date_t value) __attribute__((always_inline)) {
      return WriteDate<FORM>(value, out);
    });
  }
};

template<typename T>
struct TimeText : Unprepared<T> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TimeToStringCast::MAX_LENGTH;
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, T value) {
      return out + TimeToStringCast::Write(value, out);
    });
  }
};

struct TimeTzText : Unprepared<dtime_tz_t> {
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = TimeTzToStringCast::MAX_LENGTH;
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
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
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, T value) {
      if constexpr (std::is_same<T, timestamp_sec_t>::value ||
                    std::is_same<T, timestamp_ms_t>::value) {
        const auto micros = Cast::Operation<T, timestamp_t>(value);
        if constexpr (IS_POSTGRES<FORM>) {
          return WritePostgresTimestamp(micros, out);
        } else {
          return out + TimestampToStringCast::Write(micros, out);
        }
      } else if constexpr (IS_POSTGRES<FORM> &&
                           std::is_same<T, timestamp_t>::value) {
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
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const auto zone = state.framing.zone;
    fn([zone](char* out, T value) {
      if constexpr (IS_POSTGRES<FORM> &&
                    std::is_same<T, timestamp_tz_t>::value) {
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
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, interval_t value) {
      return out + IntervalToStringCast::Format(value, out);
    });
  }
};

struct UuidText : Unprepared<hugeint_t> {
  static constexpr bool EXACT = true;
  static constexpr idx_t MAX_BYTES = UUID::STRING_SIZE;
  static uint32_t Size(const ValueTextState&, const hugeint_t&) {
    return UUID::STRING_SIZE;
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState&,
                                                 FN&& fn) {
    fn([](char* out, const hugeint_t& value) __attribute__((always_inline)) {
      BaseUUID::ToString(value, out);
      return out + UUID::STRING_SIZE;
    });
  }
};

template<typename CORE>
struct Quoted {
  using Value = typename CORE::Value;
  static constexpr bool EXACT = CORE::EXACT;
  static constexpr idx_t MAX_BYTES = CORE::MAX_BYTES + 2;
  static void Prepare(ValueTextState& state, const Value* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    CORE::Prepare(state, values, rows, begin, count);
  }
  static uint32_t Size(const ValueTextState& state, const Value& value) {
    return CORE::Size(state, value) + 2;
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    CORE::With(state, [&](auto write) __attribute__((always_inline)) {
      fn([write](char* out, const Value& value) __attribute__((always_inline)) {
        *out = '"';
        out = write(out + 1, value);
        *out = '"';
        return out + 1;
      });
    });
  }
};

template<typename CORE>
struct DelimiterEscaped {
  using Value = typename CORE::Value;
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = 2 * CORE::MAX_BYTES;
  static void Prepare(ValueTextState& state, const Value* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    CORE::Prepare(state, values, rows, begin, count);
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const auto match = MatchAny(state.framing.escaped_delimiter);
    CORE::With(state, [&](auto write) __attribute__((always_inline)) {
      fn([write, match](char* out,
                        const Value& value) __attribute__((always_inline)) {
        const auto size = static_cast<idx_t>(write(out, value) - out);
        const auto escapes = CountSpecials(std::string_view(out, size), match);
        PrefixInPlace(out, size, escapes, 0, match, '\\');
        return out + size + escapes;
      });
    });
  }
};

template<typename CORE, bool FORCE, uint8_t CHECKS>
struct CsvQuotedText {
  using Value = typename CORE::Value;
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = 2 * CORE::MAX_BYTES + 2;
  static void Prepare(ValueTextState& state, const Value* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    CORE::Prepare(state, values, rows, begin, count);
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const CsvQuoting& quoting = *state.framing.csv;
    CORE::With(state, [&](auto write) __attribute__((always_inline)) {
      fn([write, &quoting](char* out,
                           const Value& value) __attribute__((always_inline)) {
        const auto size = static_cast<idx_t>(write(out, value) - out);
        if constexpr (!FORCE) {
          if (!CsvQuotes<CHECKS>(quoting, *quoting.specials,
                                 std::string_view(out, size))) {
            return out + size;
          }
        }
        return out + CsvQuoteInPlace(out, size, quoting.quote, quoting.escape);
      });
    });
  }
};

template<typename CORE, bool ESCAPE>
struct NestedQuotedText {
  using Value = typename CORE::Value;
  static constexpr bool EXACT = false;
  static constexpr idx_t MAX_BYTES = 2 * CORE::MAX_BYTES;
  static void Prepare(ValueTextState& state, const Value* values,
                      const VectorRows& rows, idx_t begin, idx_t count) {
    CORE::Prepare(state, values, rows, begin, count);
  }
  template<typename FN>
  [[gnu::always_inline]] static inline void With(const ValueTextState& state,
                                                 FN&& fn) {
    const ByteSet& quotes = *state.framing.quote_specials;
    const auto wrap = state.framing.wrap;
    const auto match = MatchAny(state.framing.escaped_delimiter);
    CORE::With(state, [&](auto write) __attribute__((always_inline)) {
      fn([write, &quotes, wrap, match](
           char* out, const Value& value) __attribute__((always_inline)) {
        const auto size = static_cast<idx_t>(write(out, value) - out);
        const std::string_view text(out, size);
        const idx_t escapes = ESCAPE ? CountSpecials(text, match) : 0;
        if (!quotes.In(text)) {
          if constexpr (ESCAPE) {
            PrefixInPlace(out, size, escapes, 0, match, '\\');
          }
          return out + size + escapes;
        }
        if constexpr (ESCAPE) {
          PrefixInPlace(out, size, escapes, wrap.size(), match, '\\');
        } else {
          memmove(out + wrap.size(), out, size);
        }
        memcpy(out, wrap.data(), wrap.size());
        memcpy(out + wrap.size() + size + escapes, wrap.data(), wrap.size());
        return out + size + escapes + 2 * wrap.size();
      });
    });
  }
};

bool CsvMayQuote(const CsvQuoting& quoting, std::string_view alphabet) {
  if (quoting.quote == '\0') {
    return false;
  }
  if (quoting.force || quoting.null_any_case ||
      quoting.specials->In(alphabet)) {
    return true;
  }
  if (quoting.null_str.empty()) {
    return false;
  }
  for (const char c : quoting.null_str) {
    if (alphabet.find(c) == std::string_view::npos) {
      return false;
    }
  }
  return true;
}

char* WriteNullField(const ValueTextState& state, char* out) {
  const auto null_text = state.framing.null_text;
  memcpy(out, null_text.data(), null_text.size());
  return out + null_text.size();
}

template<typename CORE>
void WriteRows(const ValueTextState& state, idx_t begin, idx_t count,
               char** cursors) {
  const auto& data = *state.data;
  const VectorRows rows(data);
  const auto values = UnifiedVectorFormat::GetData<typename CORE::Value>(data);
  CORE::With(state, [&](auto write) __attribute__((always_inline)) {
    for (idx_t row = 0; row < count; row++) {
      const auto idx = rows.Index(begin + row);
      char* out = cursors[row];
      cursors[row] =
        rows.Valid(idx) ? write(out, values[idx]) : WriteNullField(state, out);
    }
  });
}

template<typename CORE>
void SizeExact(const TextColumn& column, idx_t begin, idx_t count,
               uint32_t* sizes) {
  auto& state = *static_cast<ValueTextState*>(const_cast<void*>(column.state));
  const auto& data = *state.data;
  const VectorRows rows(data);
  const auto values = UnifiedVectorFormat::GetData<typename CORE::Value>(data);
  CORE::Prepare(state, values, rows, begin, count);
  const auto null_size = static_cast<uint32_t>(state.framing.null_text.size());
  for (idx_t row = 0; row < count; row++) {
    const auto idx = rows.Index(begin + row);
    sizes[row] = rows.Valid(idx) ? CORE::Size(state, values[idx]) : null_size;
  }
}

template<typename CORE>
void WriteExact(const TextColumn& column, idx_t begin, idx_t count,
                char** cursors) {
  WriteRows<CORE>(*static_cast<const ValueTextState*>(column.state), begin,
                  count, cursors);
}

template<typename CORE>
void RenderBounded(const void* state, idx_t begin, idx_t count,
                   char** cursors) {
  auto& text_state = *static_cast<ValueTextState*>(const_cast<void*>(state));
  const VectorRows rows(*text_state.data);
  CORE::Prepare(
    text_state,
    UnifiedVectorFormat::GetData<typename CORE::Value>(*text_state.data), rows,
    begin, count);
  WriteRows<CORE>(text_state, begin, count, cursors);
}

struct ValueBinder {
  ValueTextState& state;
  TextRenderedColumn& rendered;

  template<typename CORE>
  TextColumn Bind() {
    if (state.framing.csv) {
      if (state.framing.csv->force) {
        return BindCore<CsvQuotedText<CORE, true, 0>>();
      }
      return WithCsvQuoteChecks(
        CsvQuoteChecks(*state.framing.csv), [&](auto checks) {
          return BindCore<
            CsvQuotedText<CORE, false, decltype(checks)::value>>();
        });
    }
    if (state.framing.quote_specials) {
      if (state.framing.escaped_delimiter != '\0') {
        return BindCore<NestedQuotedText<CORE, true>>();
      }
      return BindCore<NestedQuotedText<CORE, false>>();
    }
    if (state.framing.escaped_delimiter != '\0') {
      return BindCore<DelimiterEscaped<CORE>>();
    }
    return BindCore<CORE>();
  }

  template<typename CORE>
  TextColumn BindCore() {
    if constexpr (CORE::EXACT) {
      TextColumn column;
      column.size = SizeExact<CORE>;
      column.write = WriteExact<CORE>;
      column.state = &state;
      return column;
    } else {
      const idx_t bound =
        std::max<idx_t>(CORE::MAX_BYTES + 2 * state.framing.wrap.size(),
                        state.framing.null_text.size());
      return rendered.Bind(RenderBounded<CORE>, bound, &state);
    }
  }

  template<typename FORM, typename T>
  TextColumn BindFloat() {
    if constexpr (IS_POSTGRES<FORM>) {
      if (!PostgresFloatShortest(state.framing.extra_float_digits)) {
        state.digits = PostgresFloatDigits<T>(state.framing.extra_float_digits);
        return Bind<ReducedFloatText<T>>();
      }
    }
    return Bind<FloatText<FORM, T>>();
  }

  template<typename FORM, typename CORE>
  TextColumn BindForm() {
    if constexpr (IS_JSON<FORM>) {
      return Bind<Quoted<CORE>>();
    } else {
      return Bind<CORE>();
    }
  }

  template<typename FORM>
  TextColumn Dispatch(const LogicalType& type) {
    switch (type.id()) {
      case LogicalTypeId::BOOLEAN:
        return Bind<BooleanText<TextOf<FORM>>>();
      case LogicalTypeId::TINYINT:
        return Bind<IntegerText<int8_t>>();
      case LogicalTypeId::SMALLINT:
        return Bind<IntegerText<int16_t>>();
      case LogicalTypeId::INTEGER:
        return Bind<IntegerText<int32_t>>();
      case LogicalTypeId::BIGINT:
        return Bind<IntegerText<int64_t>>();
      case LogicalTypeId::UTINYINT:
        return Bind<IntegerText<uint8_t>>();
      case LogicalTypeId::USMALLINT:
        return Bind<IntegerText<uint16_t>>();
      case LogicalTypeId::UINTEGER:
        return Bind<IntegerText<uint32_t>>();
      case LogicalTypeId::UBIGINT:
        return Bind<IntegerText<uint64_t>>();
      case LogicalTypeId::HUGEINT:
        return Bind<HugeText<hugeint_t>>();
      case LogicalTypeId::UHUGEINT:
        return Bind<HugeText<uhugeint_t>>();
      case LogicalTypeId::DECIMAL:
        state.width = DecimalType::GetWidth(type);
        state.scale = DecimalType::GetScale(type);
        if (IS_JSON<FORM> && state.width <= kJsonDecimalWidth) {
          switch (type.InternalType()) {
            case PhysicalType::INT16:
              return Bind<JsonDecimalText<int16_t>>();
            case PhysicalType::INT32:
              return Bind<JsonDecimalText<int32_t>>();
            default:
              return Bind<JsonDecimalText<int64_t>>();
          }
        }
        switch (type.InternalType()) {
          case PhysicalType::INT16:
            return Bind<DecimalText<int16_t>>();
          case PhysicalType::INT32:
            return Bind<DecimalText<int32_t>>();
          case PhysicalType::INT64:
            return Bind<DecimalText<int64_t>>();
          default:
            return Bind<HugeDecimalText>();
        }
      case LogicalTypeId::FLOAT:
        return BindFloat<FORM, float>();
      case LogicalTypeId::DOUBLE:
        return BindFloat<FORM, double>();
      case LogicalTypeId::DATE:
        return BindForm<FORM, DateText<TextOf<FORM>>>();
      case LogicalTypeId::TIME:
        return BindForm<FORM, TimeText<dtime_t>>();
      case LogicalTypeId::TIME_NS:
        return BindForm<FORM, TimeText<dtime_ns_t>>();
      case LogicalTypeId::TIME_TZ:
        return BindForm<FORM, TimeTzText>();
      case LogicalTypeId::TIMESTAMP:
        return BindForm<FORM, TimestampText<FORM, timestamp_t>>();
      case LogicalTypeId::TIMESTAMP_NS:
        return BindForm<FORM, TimestampText<FORM, timestamp_ns_t>>();
      case LogicalTypeId::TIMESTAMP_SEC:
        return BindForm<FORM, TimestampText<FORM, timestamp_sec_t>>();
      case LogicalTypeId::TIMESTAMP_TZ:
        return BindForm<FORM, TimestampTzText<FORM, timestamp_tz_t>>();
      case LogicalTypeId::TIMESTAMP_TZ_NS:
        return BindForm<FORM, TimestampTzText<FORM, timestamp_tz_ns_t>>();
      case LogicalTypeId::TIMESTAMP_MS:
        return BindForm<FORM, TimestampText<FORM, timestamp_ms_t>>();
      case LogicalTypeId::INTERVAL:
        return BindForm<FORM, IntervalText>();
      case LogicalTypeId::UUID:
        return BindForm<FORM, UuidText>();
      default:
        throw InternalException("ValueTextColumn: no text for type %s",
                                type.ToString());
    }
  }
};

}  // namespace

template<typename FORM>
std::string_view ValueTextColumn::Alphabet(LogicalTypeId id) {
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
      return std::is_same<FORM, TextForm::DuckDB>::value
               ? "-+.0123456789enaif"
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

template<typename FORM>
TextColumn ValueTextColumn::Bind(const LogicalType& type,
                                 const UnifiedVectorFormat& data,
                                 const ValueTextFraming& framing) {
  state.data = &data;
  state.framing = framing;
  const auto alphabet = Alphabet<FORM>(type.id());
  if (framing.escaped_delimiter != '\0' &&
      alphabet.find(framing.escaped_delimiter) == std::string_view::npos) {
    state.framing.escaped_delimiter = '\0';
  }
  if (framing.csv && !CsvMayQuote(*framing.csv, alphabet)) {
    state.framing.csv = nullptr;
  }
  if (framing.quote_specials && !framing.quote_specials->In(alphabet)) {
    state.framing.quote_specials = nullptr;
    state.framing.wrap = {};
  }
  ValueBinder binder{state, rendered};
  return binder.Dispatch<FORM>(type);
}

template std::string_view ValueTextColumn::Alphabet<TextForm::DuckDB>(
  LogicalTypeId id);
template std::string_view ValueTextColumn::Alphabet<TextForm::Postgres>(
  LogicalTypeId id);
template std::string_view ValueTextColumn::Alphabet<TextForm::Json>(
  LogicalTypeId id);
template TextColumn ValueTextColumn::Bind<TextForm::DuckDB>(
  const LogicalType& type, const UnifiedVectorFormat& data,
  const ValueTextFraming& framing);
template TextColumn ValueTextColumn::Bind<TextForm::Postgres>(
  const LogicalType& type, const UnifiedVectorFormat& data,
  const ValueTextFraming& framing);
template TextColumn ValueTextColumn::Bind<TextForm::Json>(
  const LogicalType& type, const UnifiedVectorFormat& data,
  const ValueTextFraming& framing);

}  // namespace duckdb
