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

#include "iresearch/types/operator/cast.hpp"
#include "iresearch/types/text/parse.hpp"
#include "server/function/scalar/date/strftime_format.hpp"

namespace duckdb {

[[gnu::always_inline]] inline void MakeString(const char* value, idx_t size,
                                              const char* limit,
                                              string_t& out) {
  if (size <= string_t::INLINE_LENGTH &&
      limit - value >= static_cast<std::ptrdiff_t>(string_t::INLINE_BYTES)) {
    out.SetInlined(value, static_cast<uint32_t>(size));
    return;
  }
  out = string_t(value, UnsafeNumericCast<uint32_t>(size));
}

inline bool IsIsoDateFormat(const StrpTimeFormat& format) {
  return format.format_specifier == "%Y-%m-%d";
}

template<typename T>
struct ParsedAs {
  using type = T;
};

template<typename FORM, typename T>
struct IntegerParser {
  [[gnu::always_inline]] bool operator()(const char* value, idx_t size,
                                         T& out) const {
    return TextParse::Integer<FORM>(value, size, limit, out).Ok();
  }
  const char* limit;
};

template<typename FORM, typename T>
struct FloatParser {
  [[gnu::always_inline]] bool operator()(const char* value, idx_t size,
                                         T& out) const {
    return TextParse::Float<FORM>(value, size, limit, separator, out).Ok();
  }
  const char* limit;
  char separator;
};

struct DoubleCheck {
  [[gnu::always_inline]] bool operator()(const char* value, idx_t size,
                                         double& out) const {
    return TextParse::PlainDecimalSyntax(value, size, limit, separator) ||
           TextParse::Float<TextForm::DuckDBStrict>(value, size, limit,
                                                    separator, out)
             .Ok();
  }
  const char* limit;
  char separator;
};

template<typename T>
struct DecimalParser {
  [[gnu::always_inline]] bool operator()(const char* value, idx_t size,
                                         T& out) const {
    return TextParse::Decimal(value, size, limit, separator, width, scale, out)
      .Ok();
  }
  const char* limit;
  char separator;
  uint8_t width;
  uint8_t scale;
};

struct ValueParseContext {
  const StrpTimeFormat* date_format;
  const StrpTimeFormat* timestamp_format;
  const char* limit;
  char separator;
};

template<typename FORM, typename FN, typename UNSUPPORTED>
bool VisitValueParser(const LogicalType& type, const ValueParseContext& context,
                      FN&& fn, UNSUPPORTED&& unsupported) {
  static constexpr bool STRICT = TextParse::STRICT_FORM<FORM>;
  const char separator = context.separator;
  const char* limit = context.limit;
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return fn(ParsedAs<bool>(), [](const char* value, idx_t size, bool& out) {
        return TryCastStringBool(value, size, out, STRICT);
      });
    case LogicalTypeId::TINYINT:
      return fn(ParsedAs<int8_t>(), IntegerParser<FORM, int8_t>{limit});
    case LogicalTypeId::SMALLINT:
      return fn(ParsedAs<int16_t>(), IntegerParser<FORM, int16_t>{limit});
    case LogicalTypeId::INTEGER:
      return fn(ParsedAs<int32_t>(), IntegerParser<FORM, int32_t>{limit});
    case LogicalTypeId::BIGINT:
      return fn(ParsedAs<int64_t>(), IntegerParser<FORM, int64_t>{limit});
    case LogicalTypeId::UTINYINT:
      return fn(ParsedAs<uint8_t>(), IntegerParser<FORM, uint8_t>{limit});
    case LogicalTypeId::USMALLINT:
      return fn(ParsedAs<uint16_t>(), IntegerParser<FORM, uint16_t>{limit});
    case LogicalTypeId::UINTEGER:
      return fn(ParsedAs<uint32_t>(), IntegerParser<FORM, uint32_t>{limit});
    case LogicalTypeId::UBIGINT:
      return fn(ParsedAs<uint64_t>(), IntegerParser<FORM, uint64_t>{limit});
    case LogicalTypeId::HUGEINT:
      return fn(ParsedAs<hugeint_t>(), IntegerParser<FORM, hugeint_t>{limit});
    case LogicalTypeId::UHUGEINT:
      return fn(ParsedAs<uhugeint_t>(), IntegerParser<FORM, uhugeint_t>{limit});
    case LogicalTypeId::DOUBLE:
      return fn(ParsedAs<double>(),
                FloatParser<FORM, double>{limit, separator});
    case LogicalTypeId::FLOAT:
      return fn(ParsedAs<float>(), FloatParser<FORM, float>{limit, separator});
    case LogicalTypeId::DATE: {
      const auto format = context.date_format;
      if (!format->Empty()) {
        const bool iso = IsIsoDateFormat(*format);
        return fn(ParsedAs<date_t>(),
                  [format, iso](const char* value, idx_t size, date_t& out) {
                    return (iso && FastDate(value, size, out)) ||
                           format->TryParseDate(value, size, out);
                  });
      }
      return fn(ParsedAs<date_t>(),
                [](const char* value, idx_t size, date_t& out) {
                  return TextParse::Date<FORM>(value, size, out).Ok();
                });
    }
    case LogicalTypeId::TIME:
      return fn(ParsedAs<dtime_t>(),
                [](const char* value, idx_t size, dtime_t& out) {
                  return TextParse::Time<FORM>(value, size, out).Ok();
                });
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ: {
      const auto format = context.timestamp_format;
      if (!format->Empty()) {
        return fn(ParsedAs<timestamp_t>(),
                  [format](const char* value, idx_t size, timestamp_t& out) {
                    return format->TryParseTimestamp(value, size, out);
                  });
      }
      if (type.id() == LogicalTypeId::TIMESTAMP) {
        return fn(ParsedAs<timestamp_t>(),
                  [](const char* value, idx_t size, timestamp_t& out) {
                    return TextParse::Timestamp<FORM>(value, size, out).Ok();
                  });
      }
      return fn(ParsedAs<timestamp_t>(),
                [](const char* value, idx_t size, timestamp_t& out) {
                  return FastTimestamp(value, size, out) ||
                         Timestamp::TryConvertTimestamp(value, size, out, true,
                                                        nullptr, STRICT) ==
                           TimestampCastResult::SUCCESS;
                });
    }
    case LogicalTypeId::DECIMAL: {
      uint8_t width;
      uint8_t scale;
      type.GetDecimalProperties(width, scale);
      switch (type.InternalType()) {
        case PhysicalType::INT16:
          return fn(ParsedAs<int16_t>(),
                    DecimalParser<int16_t>{limit, separator, width, scale});
        case PhysicalType::INT32:
          return fn(ParsedAs<int32_t>(),
                    DecimalParser<int32_t>{limit, separator, width, scale});
        case PhysicalType::INT64:
          return fn(ParsedAs<int64_t>(),
                    DecimalParser<int64_t>{limit, separator, width, scale});
        case PhysicalType::INT128:
          return fn(ParsedAs<hugeint_t>(),
                    DecimalParser<hugeint_t>{limit, separator, width, scale});
        default:
          throw InternalException("Invalid physical type for a decimal");
      }
    }
    default:
      return unsupported();
  }
}

template<typename FORM, typename FN>
bool WithValueParser(const LogicalType& type, const ValueParseContext& context,
                     FN&& fn) {
  return VisitValueParser<FORM>(
    type, context, std::forward<FN>(fn), [&]() -> bool {
      throw InternalException("No value parser for %s", type.ToString());
    });
}

template<typename FN>
bool WithValueCheck(const LogicalType& type, const ValueParseContext& context,
                    FN&& fn) {
  if (type.id() == LogicalTypeId::DOUBLE) {
    return fn(ParsedAs<double>(),
              DoubleCheck{context.limit, context.separator});
  }
  return WithValueParser<TextForm::DuckDBStrict>(type, context,
                                                 std::forward<FN>(fn));
}

bool HasValueParser(const LogicalType& type);
bool ParsesTextDirectly(const LogicalType& type, char thousands_separator,
                        bool zone_names);
bool ValueParses(const LogicalType& type, const char* value, idx_t size,
                 const ValueParseContext& context);

}  // namespace duckdb
