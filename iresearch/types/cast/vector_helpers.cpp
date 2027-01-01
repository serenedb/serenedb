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

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>

#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

NestedChildText VectorCastHelpers::BindChildText(BindCastInput& input,
                                                 const LogicalType& type) {
  if (!type.IsNested()) {
    return {CalculateEscapedStringLength, WriteEscapedString};
  }
  if (type.IsNamed() &&
      input.function_set.HasExactRegisteredCast(type, LogicalType::VARCHAR)) {
    return {CalculateOwnTextLength, WriteEscapedString};
  }
  return {CalculateStringLength, WriteString};
}

static bool IsNull(std::string_view text) {
  return absl::EqualsIgnoreCase(text, "null");
}

static const ByteSet NESTED_TEXT_SPECIALS("\\'\"[]{}()");

template<bool RESPECT_SCOPES>
static string_t UnescapePart(Vector& vec, std::string_view text) {
  auto allocated_string = StringVector::EmptyString(vec, text.size());
  auto string_data = allocated_string.GetDataWriteable();
  bool quoted = false;
  char quote_char = '\0';
  std::vector<char> scopes;
  const char* written = RewriteSpecials(
    string_data, text, NESTED_TEXT_SPECIALS,
    [&](char*& out, idx_t at) -> idx_t {
      const char current_char = text[at];
      if (current_char == '\\' &&
          (quoted || (scopes.empty() && at + 1 < text.size() &&
                      (text[at + 1] == '\'' || text[at + 1] == '"')))) {
        if (!scopes.empty()) {
          *out++ = current_char;
        }
        if (at + 1 < text.size()) {
          *out++ = text[at + 1];
          return at + 2;
        }
        return at + 1;
      }
      if (current_char == '\'' || current_char == '"') {
        if (quoted && current_char == quote_char) {
          quoted = false;
          if (scopes.empty()) {
            return at + 1;
          }
        } else if (!quoted) {
          quoted = true;
          quote_char = current_char;
          if (scopes.empty()) {
            return at + 1;
          }
        }
      }
      if (!quoted && !scopes.empty() && current_char == scopes.back()) {
        scopes.pop_back();
      }
      if (RESPECT_SCOPES && !quoted &&
          (current_char == '[' || current_char == '{' || current_char == '(')) {
        scopes.push_back(DuckDBListGrammar::Closer(current_char));
      }
      *out++ = current_char;
      return at + 1;
    });
  return string_t(string_data,
                  UnsafeNumericCast<uint32_t>(written - string_data));
}

template<bool RESPECT_SCOPES = true>
static string_t HandleString(Vector& vec, std::string_view text) {
  const idx_t special = FindSpecial(text, 0, NESTED_TEXT_SPECIALS);
  if (special == text.size()) {
    return string_t(text.data(), UnsafeNumericCast<uint32_t>(text.size()));
  }
  if (special == 0 && (text[0] == '\'' || text[0] == '"')) {
    const idx_t close = FindSpecial(text, 1, NESTED_TEXT_SPECIALS);
    if (close + 1 == text.size() && text[close] == text[0]) {
      return string_t(text.data() + 1,
                      UnsafeNumericCast<uint32_t>(text.size() - 2));
    }
  }
  return UnescapePart<RESPECT_SCOPES>(vec, text);
}

IRS_FORCE_INLINE bool NestedTextParts::Set(idx_t idx, std::string_view text) {
  if (IsNull(text)) {
    SetNull(idx);
    return false;
  }
  _data[idx] = HandleString(_vector, text);
  return true;
}

bool SplitListText(const string_t& input, char delimiter, idx_t& end,
                   NestedTextParts& parts, const CastParameters& parameters) {
  return SplitDuckDBList(
    input.AsView(), delimiter,
    [&](std::string_view element) {
      parts.Reserve(end + 1);
      parts.Set(end++, element);
    },
    [&] { parameters.InterruptCheck(); });
}

bool SplitArrayText(const string_t& input, idx_t begin, idx_t array_size,
                    idx_t& elements, NestedTextParts& parts,
                    const CastParameters& parameters) {
  return SplitDuckDBList(
    input.AsView(), ',',
    [&](std::string_view element) {
      if (const auto idx = elements++; idx < array_size) {
        parts.Set(begin + idx, element);
      }
    },
    [&] { parameters.InterruptCheck(); });
}

bool SplitMapText(const string_t& input, idx_t& end, NestedTextParts& keys,
                  NestedTextParts& values, const CastParameters& parameters) {
  return SplitDuckDBMap(
    input.AsView(),
    [&](std::string_view key) {
      keys.Reserve(end + 1);
      values.Reserve(end + 1);
      if (!keys.Set(end, key)) {
        values.SetNull(end++);
        return false;
      }
      return true;
    },
    [&](std::string_view value) { values.Set(end++, value); },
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
    [&](std::string_view value) {
      idx_t child_idx;
      if (named.IsValid()) {
        child_idx = named.GetIndex();
        named = optional_idx();
        next_key++;
      } else if (next_child == children.size()) {
        return false;
      } else {
        child_idx = next_child++;
      }
      auto& child = children[child_idx];
      if (child.Set(row, value)) {
        child.SetValid(row);
      }
      return true;
    });
}

std::string MalformedNestedText(const string_t& text,
                                const LogicalType& target) {
  return absl::StrCat("Type VARCHAR with value '", text.AsView(),
                      "' can't be cast to the destination type ",
                      target.ToString());
}

}  // namespace duckdb
