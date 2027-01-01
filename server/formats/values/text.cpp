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

#include <algorithm>
#include <cstring>

#include "iresearch/types/text/value_text.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/string/csv_quoting.hpp"
#include "iresearch/vector/rows.hpp"
#include "server/formats/rows/writer.hpp"

namespace duckdb {
namespace {

template<typename CORE>
struct DelimiterEscaped {
  using Value = CORE::Value;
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
  using Value = CORE::Value;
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
  using Value = CORE::Value;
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
    if (!alphabet.contains(c)) {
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
};

}  // namespace

template<typename FORM>
TextColumn ValueTextColumn::Bind(const LogicalType& type,
                                 const UnifiedVectorFormat& data,
                                 const ValueTextFraming& framing) {
  state.zone = framing.zone;
  state.data = &data;
  state.framing = framing;
  const auto alphabet = value_text::Alphabet<FORM>(type.id());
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
  return value_text::Visit<FORM>(
    type, framing.extra_float_digits, state,
    [&]<typename CORE> { return binder.Bind<CORE>(); });
}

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
