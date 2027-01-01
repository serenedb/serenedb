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

#include "server/formats/values/nested_text.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <cstring>

#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/string/scattered_texts.hpp"
#include "iresearch/utils/string/util.hpp"

namespace duckdb {
namespace {

constexpr std::string_view WHITESPACE = " \t\n\v\f\r";

bool IsControl(char c) { return c >= '\b' && c <= '\r'; }

char ControlLetter(char c) {
  switch (c) {
    case '\b':
      return 'b';
    case '\t':
      return 't';
    case '\n':
      return 'n';
    case '\v':
      return 'v';
    case '\f':
      return 'f';
    default:
      return 'r';
  }
}

}  // namespace

TextEscaping::TextEscaping(std::string quote_p, uint32_t backslashes_p,
                           char delimiter_p, bool controls_p, char comment_p)
  : quote(std::move(quote_p)),
    backslashes(backslashes_p),
    delimiter(delimiter_p),
    comment(comment_p),
    controls(controls_p) {
  if (quote != "\"") {
    specials.Add('"');
  }
  if (backslashes != 1) {
    specials.Add('\\');
  }
  if (controls) {
    specials.AddRange('\b', '\r');
  }
  for (const char mark : {delimiter, comment}) {
    if (mark != '\0') {
      specials.Add(mark);
    }
  }
  identity = quote == "\"" && backslashes == 1 && !controls &&
             delimiter == '\0' && comment == '\0';
}

TextEscaping TextEscaping::InArray() const {
  return TextEscaping(absl::StrCat(std::string(backslashes, '\\'), quote),
                      backslashes * 2, delimiter, controls, comment);
}

idx_t TextEscaping::EscapedLength(std::string_view raw) const {
  return EscapedSize(raw, specials, [&](char c) -> idx_t {
    if (c == '"') {
      return quote.size() - 1;
    }
    if (c == '\\') {
      return backslashes - 1;
    }
    return 1;
  });
}

char* TextEscaping::EscapeTo(char* out, std::string_view raw) const {
  return WriteEscaped(out, raw, specials, [&](char* cursor, char c) {
    if (c == '"') {
      return PutText(cursor, quote);
    }
    if (c == '\\') {
      memset(cursor, '\\', backslashes);
      return cursor + backslashes;
    }
    cursor[0] = '\\';
    cursor[1] = controls && IsControl(c) ? ControlLetter(c) : c;
    return cursor + 2;
  });
}

char* TextEscaping::Write(char* out, std::string_view raw) const {
  return identity ? PutText(out, raw) : EscapeTo(out, raw);
}

std::string TextEscaping::Escape(std::string_view raw) const {
  std::string result;
  const auto size = Size(raw);
  result.resize_and_overwrite(size, [&](char* out, size_t) {
    Write(out, raw);
    return size;
  });
  return result;
}

ByteSet TextQuotingSpecials(TextQuoting quoting, char separator) {
  ByteSet set;
  if (quoting == TextQuoting::Array) {
    for (const char c : std::string_view("{}\"\\")) {
      set.Add(c);
    }
    set.Add(separator);
  } else if (quoting == TextQuoting::Record) {
    for (const char c : std::string_view(",()\"\\")) {
      set.Add(c);
    }
  } else {
    return set;
  }
  for (const char c : WHITESPACE) {
    set.Add(c);
  }
  return set;
}

template<bool RENDERED>
TextColumn TextQuotedColumn::Bind(const UnifiedVectorFormat& rows_p,
                                  const TextQuotedFraming& framing_p) {
  row_data = &rows_p;
  if (config.quoting != framing_p.quoting ||
      config.separator != framing_p.separator) {
    quotes = TextQuotingSpecials(framing_p.quoting, framing_p.separator);
  }
  config = framing_p;
  TextColumn column;
  column.state = this;
  switch (config.quoting) {
    case TextQuoting::None:
      if (config.escaping->Identity()) {
        column.size = SizePlain<RENDERED>;
        column.write = WritePlain<RENDERED>;
      } else {
        column.size = Size<TextQuoting::None, RENDERED, false, 0>;
        column.write = Write<TextQuoting::None, RENDERED>;
      }
      break;
    case TextQuoting::Array:
      column.size = Size<TextQuoting::Array, RENDERED, false, 0>;
      column.write = Write<TextQuoting::Array, RENDERED>;
      break;
    case TextQuoting::Record:
      column.size = Size<TextQuoting::Record, RENDERED, false, 0>;
      column.write = Write<TextQuoting::Record, RENDERED>;
      break;
    case TextQuoting::Csv:
      if (config.csv->force && config.csv->quote != '\0') {
        column.size = Size<TextQuoting::Csv, RENDERED, true, 0>;
      } else {
        column.size = WithCsvQuoteChecks(
          CsvQuoteChecks(*config.csv), [](auto checks) -> TextColumn::Size {
            return Size<TextQuoting::Csv, RENDERED, false,
                        decltype(checks)::value>;
          });
      }
      column.write = Write<TextQuoting::Csv, RENDERED>;
      break;
  }
  return column;
}

TextColumn TextQuotedColumn::BindStrings(const UnifiedVectorFormat& strings,
                                         const TextQuotedFraming& framing_p) {
  return Bind<false>(strings, framing_p);
}

TextColumn TextQuotedColumn::BindRendered(const TextColumn& raw_p,
                                          const UnifiedVectorFormat& rows_p,
                                          const TextQuotedFraming& framing_p) {
  raw = raw_p;
  return Bind<true>(rows_p, framing_p);
}

template<bool RENDERED>
std::string_view TextQuotedColumn::View(idx_t slot, idx_t idx) const {
  if constexpr (RENDERED) {
    return std::string_view(raw_ends[slot] - raw_sizes[slot], raw_sizes[slot]);
  } else {
    return UnifiedVectorFormat::GetData<string_t>(*row_data)[idx].AsView();
  }
}

void TextQuotedColumn::Render(idx_t begin, idx_t count) {
  raw_sizes.resize(count);
  if (count > 0) {
    raw.size(raw, begin, count, raw_sizes.data());
  }
  idx_t total = 0;
  for (idx_t i = 0; i < count; i++) {
    total += raw_sizes[i];
  }
  scratch.resize_and_overwrite(total, [](char*, size_t size) { return size; });
  raw_ends.resize(count);
  PlaceTexts(raw_sizes.data(), count, scratch.data(), raw_ends.data());
  if (count > 0) {
    raw.write(raw, begin, count, raw_ends.data());
  }
}

template<bool RENDERED>
void TextQuotedColumn::SizePlain(const TextColumn& column, idx_t begin,
                                 idx_t count, uint32_t* sizes) {
  auto& self = *static_cast<TextQuotedColumn*>(const_cast<void*>(column.state));
  self.first = begin;
  if constexpr (RENDERED) {
    self.Render(begin, count);
  }
  const VectorRows rows(*self.row_data);
  const auto null_size = NumericCast<uint32_t>(self.config.null_text.size());
  for (idx_t i = 0; i < count; i++) {
    const auto idx = rows.Index(begin + i);
    sizes[i] = rows.Valid(idx)
                 ? string_t::CheckedSize(self.View<RENDERED>(i, idx).size())
                 : null_size;
  }
}

template<bool RENDERED>
void TextQuotedColumn::WritePlain(const TextColumn& column, idx_t begin,
                                  idx_t count, char** cursors) {
  const auto& self = *static_cast<const TextQuotedColumn*>(column.state);
  const VectorRows rows(*self.row_data);
  const auto null_text = self.config.null_text;
  const auto text_at = [&](idx_t i) IRS_FORCE_INLINE {
    return rows.Find(UnifiedVectorFormat::GetData<string_t>(*self.row_data),
                     begin + i);
  };
  const bool scattered = !RENDERED && irs::AreTextsScattered(count, text_at);
  for (idx_t i = 0; i < count; i++) {
    if (scattered) {
      irs::PrefetchTextAhead(i, count, text_at);
    }
    const auto idx = rows.Index(begin + i);
    cursors[i] =
      PutText(cursors[i], rows.Valid(idx)
                            ? self.View<RENDERED>(begin + i - self.first, idx)
                            : null_text);
  }
}

template<TextQuoting QUOTING, bool RENDERED, bool FORCE, uint8_t CHECKS>
void TextQuotedColumn::Size(const TextColumn& column, idx_t begin, idx_t count,
                            uint32_t* sizes) {
  auto& self = *static_cast<TextQuotedColumn*>(const_cast<void*>(column.state));
  self.first = begin;
  if constexpr (RENDERED) {
    self.Render(begin, count);
  }
  self.classes.resize(count);
  const VectorRows rows(*self.row_data);
  const auto& framing = self.config;
  const auto null_size = NumericCast<uint32_t>(framing.null_text.size());
  const ByteSet quotes =
    QUOTING == TextQuoting::Csv ? *framing.csv->specials : self.quotes;
  const auto text_at = [&](idx_t i) IRS_FORCE_INLINE {
    return rows.Find(UnifiedVectorFormat::GetData<string_t>(*self.row_data),
                     begin + i);
  };
  const bool scattered = !RENDERED && irs::AreTextsScattered(count, text_at);
  for (idx_t i = 0; i < count; i++) {
    if (scattered) {
      irs::PrefetchTextAhead(i, count, text_at);
    }
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      sizes[i] = null_size;
      continue;
    }
    const auto text = self.View<RENDERED>(i, idx);
    if constexpr (QUOTING == TextQuoting::Csv) {
      self.classes[i] =
        CsvClassify<FORCE, CHECKS>(*framing.csv, quotes, text, sizes[i]);
    } else if constexpr (QUOTING == TextQuoting::None) {
      sizes[i] = string_t::CheckedSize(framing.escaping->EscapedLength(text));
    } else {
      bool quoted;
      if constexpr (QUOTING == TextQuoting::Array) {
        quoted = text.empty() || absl::EqualsIgnoreCase(text, "null") ||
                 quotes.In(text);
      } else {
        quoted = text.empty() || quotes.In(text);
      }
      self.classes[i] = quoted;
      sizes[i] = string_t::CheckedSize(framing.escaping->EscapedLength(text) +
                                       (quoted ? 2 * framing.wrap.size() : 0));
    }
  }
}

template<TextQuoting QUOTING, bool RENDERED>
void TextQuotedColumn::Write(const TextColumn& column, idx_t begin, idx_t count,
                             char** cursors) {
  const auto& self = *static_cast<const TextQuotedColumn*>(column.state);
  const VectorRows rows(*self.row_data);
  const auto& framing = self.config;
  for (idx_t i = 0; i < count; i++) {
    char*& out = cursors[i];
    const auto idx = rows.Index(begin + i);
    if (!rows.Valid(idx)) {
      out = PutText(out, framing.null_text);
      continue;
    }
    const idx_t slot = begin + i - self.first;
    const auto text = self.View<RENDERED>(slot, idx);
    if constexpr (QUOTING == TextQuoting::Csv) {
      out = CsvWriteClassified(*framing.csv, out, text, self.classes[slot]);
    } else if constexpr (QUOTING == TextQuoting::None) {
      out = framing.escaping->EscapeTo(out, text);
    } else {
      const bool quoted = self.classes[slot];
      if (quoted) {
        out = PutText(out, framing.wrap);
      }
      out = framing.escaping->EscapeTo(out, text);
      if (quoted) {
        out = PutText(out, framing.wrap);
      }
    }
  }
}

}  // namespace duckdb
