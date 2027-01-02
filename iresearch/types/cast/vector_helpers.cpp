////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/types/cast/vector_helpers.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <string_view>

#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

static bool IsNull(std::string_view text) {
  return absl::EqualsIgnoreCase(text, "null");
}

static bool IsQuote(char c) { return c == '\'' || c == '"'; }

template<bool RESPECT_SCOPES = true>
static string_t HandleString(Vector& vec, std::string_view text) {
  const idx_t quote = FindSpecial(text, 0, MatchAny('\'', '"'));
  if (quote == text.size()) {
    return string_t::Unsafe(text);
  }
  if (quote == 0 && text.back() == text.front() &&
      FindSpecial(text, 1, MatchAny(text.front(), '\\')) + 1 == text.size()) {
    return string_t::Unsafe(text.substr(1, text.size() - 2));
  }
  auto result = StringVector::EmptyString(vec, text.size());
  auto* const begin = result.GetDataWriteable();
  char quoted = '\0';
  const auto* const end = RewriteSpecials(
    begin, text, MatchAny('\\', '\'', '"', '[', '{', '('),
    [&](char*& out, idx_t at) -> idx_t {
      const char c = text[at];
      idx_t next = at + 1;
      if (c == '\\' &&
          (quoted || (next < text.size() && IsQuote(text[next])))) {
        if (next < text.size()) {
          *out++ = text[next++];
        }
        return next;
      }
      if (IsQuote(c) && (!quoted || quoted == c)) {
        quoted = quoted ? '\0' : c;
        return next;
      }
      if constexpr (RESPECT_SCOPES) {
        if (!quoted && DuckDBListGrammar::Closer(c)) {
          next = std::min<idx_t>(
            DuckDBListGrammar::SkipGroup(text, at, [] { return true; }),
            text.size());
        }
      }
      memcpy(out, text.data() + at, next - at);
      out += next - at;
      return next;
    });
  result.SetSizeAndFinalize(UnsafeNumericCast<uint32_t>(end - begin),
                            text.size());
  return result;
}

IRS_FORCE_INLINE bool NestedTextParts::Set(idx_t idx, std::string_view text,
                                           bool plain) {
  if (!plain) {
    _data[idx] = HandleString(_vector, text);
    return true;
  }
  if (IsNull(text)) {
    SetNull(idx);
    return false;
  }
  _data[idx] = string_t::Unsafe(text);
  return true;
}

bool SplitListText(const string_t& input, char delimiter, idx_t& end,
                   NestedTextParts& parts, const CastParameters& parameters) {
  return SplitDuckDBList(
    input.AsView(), delimiter,
    [&](std::string_view element, bool plain) {
      parts.Reserve(end + 1);
      parts.Set(end++, element, plain);
    },
    [&] { parameters.InterruptCheck(); });
}

bool SplitArrayText(const string_t& input, idx_t begin, idx_t array_size,
                    idx_t& elements, NestedTextParts& parts,
                    const CastParameters& parameters) {
  return SplitDuckDBList(
    input.AsView(), ',',
    [&](std::string_view element, bool plain) {
      if (const auto idx = elements++; idx < array_size) {
        parts.Set(begin + idx, element, plain);
      }
    },
    [&] { parameters.InterruptCheck(); });
}

bool SplitMapText(const string_t& input, idx_t& end, NestedTextParts& keys,
                  NestedTextParts& values, const CastParameters& parameters) {
  return SplitDuckDBMap(
    input.AsView(),
    [&](std::string_view key, bool plain) {
      keys.Reserve(end + 1);
      values.Reserve(end + 1);
      if (!keys.Set(end, key, plain)) {
        values.SetNull(end++);
        return false;
      }
      return true;
    },
    [&](std::string_view value, bool plain) {
      values.Set(end++, value, plain);
    },
    [&] { parameters.InterruptCheck(); });
}

optional_idx StructFieldNames::Find(const string_t& key) {
  if (const auto it = exact.find(key); it != exact.end()) [[likely]] {
    return it->second;
  }
  if (in_any_case.empty()) {
    for (const auto& [name, child_idx] : exact) {
      auto& first =
        in_any_case.emplace(name.GetString(), child_idx).first->second;
      first = std::min(first, child_idx);
    }
  }
  const auto field = in_any_case.find(key.AsView());
  return field != in_any_case.end() ? optional_idx(field->second)
                                    : optional_idx();
}

bool SplitStructText(const string_t& input, idx_t row,
                     StructFieldNames& child_names, Vector& key_strings,
                     std::span<NestedTextParts> children) {
  auto& last_keys = child_names.last_keys;
  optional_idx named;
  idx_t next_key = 0;
  idx_t next_child = 0;
  return SplitDuckDBStruct(
    input.AsView(),
    [&](std::string_view rest) -> idx_t {
      if (next_key >= last_keys.size() ||
          !rest.starts_with(last_keys[next_key].text)) {
        return 0;
      }
      named = last_keys[next_key].child_idx;
      return last_keys[next_key].text.size();
    },
    [&](std::string_view key, std::string_view text) {
      if (IsNull(key)) {
        return false;
      }
      named = child_names.Find(HandleString<false>(key_strings, key));
      if (!named.IsValid()) {
        return false;
      }
      if (next_key < last_keys.size()) {
        last_keys[next_key] = {text, named.GetIndex()};
      }
      return true;
    },
    [&](std::string_view value, bool plain) {
      idx_t child_idx;
      if (named.IsValid()) {
        child_idx = named.GetIndex();
        named = optional_idx();
        next_key++;
      } else if (next_child == children.size()) {
        return false;
      } else {
        child_idx = next_child++;
        if (value.empty()) {
          return true;
        }
      }
      auto& child = children[child_idx];
      if (child.Set(row, value, plain)) {
        child.SetValid(row);
      }
      return true;
    });
}

static std::string WhyMalformed(std::string_view text,
                                std::string_view opening) {
  text = absl::StripAsciiWhitespace(text);
  if (text.empty() || !DuckDBListGrammar::Closer(text.front()) ||
      !absl::StrContains(opening, text.front())) {
    return absl::StrCat(": it must start with ", opening);
  }
  std::string closing;
  char quote = '\0';
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (c == '\\') {
      ++i;
    } else if (quote) {
      quote = c == quote ? '\0' : quote;
    } else if (IsQuote(c)) {
      quote = c;
    } else if (const char closer = DuckDBListGrammar::Closer(c)) {
      closing.push_back(closer);
    } else if (!closing.empty() && (c == '}' || c == ']' || c == ')')) {
      if (c != closing.back()) {
        break;
      }
      closing.pop_back();
    }
  }
  if (quote) {
    closing = quote;
  }
  return closing.empty()
           ? std::string{}
           : absl::StrCat(": a closing ",
                          std::string_view{closing}.substr(closing.size() - 1),
                          " is missing");
}

std::string MalformedNestedText(const string_t& text,
                                const LogicalType& target) {
  const auto opening = [&] -> std::string_view {
    switch (target.id()) {
      case LogicalTypeId::MAP:
        return "{";
      case LogicalTypeId::STRUCT:
      case LogicalTypeId::TUPLE:
        return "{ or (";
      default:
        return "{ or [";
    }
  }();
  return absl::StrCat("Type VARCHAR with value '", text.AsView(),
                      "' can't be cast to the destination type ",
                      target.ToString(), WhyMalformed(text.AsView(), opening));
}

}  // namespace duckdb
