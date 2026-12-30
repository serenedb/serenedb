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

#include <absl/strings/str_cat.h>

#include <algorithm>
#include <span>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/icu/utf8_count.hpp"
#include "iresearch/utils/icu/utf8_utils.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "re2/re2.h"
#include "re2/regexp.h"
#include "re2/stringpiece.h"
#include "server/execution/expression/executor.hpp"
#include "server/function/scalar/string/regexp.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/planner/expression/function.hpp"
#include "util/utf.h"

namespace duckdb {
namespace regexp_util {

bool TryParseConstantPattern(std::optional<Value> pattern_value,
                             std::string& constant_string) {
  if (!pattern_value || pattern_value->IsNull() ||
      pattern_value->type().id() != LogicalTypeId::VARCHAR) {
    return false;
  }
  constant_string = StringValue::Get(*pattern_value);
  return true;
}

void ParseRegexOptions(const std::string& options, re2::RE2::Options& result,
                       bool* global_replace, bool* no_match_returns_input) {
  for (const char option : options) {
    switch (option) {
      case 'c':
        // case-sensitive matching
        result.set_case_sensitive(true);
        break;
      case 'i':
        // case-insensitive matching
        result.set_case_sensitive(false);
        break;
      case 'l':
        // literal matching
        result.set_literal(true);
        break;
      case 'm':
      case 'n':
      case 'p':
        // newline-sensitive matching
        result.set_dot_nl(false);
        break;
      case 's':
        // non-newline-sensitive matching
        result.set_dot_nl(true);
        break;
      case 'g':
        // global replace, only available for regexp_replace
        if (global_replace) {
          *global_replace = true;
        } else {
          THROW_SQL_ERROR(
            ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
            ERR_MSG(
              "Option 'g' (global replace) is only valid for regexp_replace"));
        }
        break;
      case 'k':
        // keep (return) the input on no match instead of an empty string
        // (regexp_extract only)
        if (no_match_returns_input) {
          *no_match_returns_input = true;
        } else {
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                          ERR_MSG("Option 'k' (keep input on no match) is only "
                                  "valid for regexp_extract"));
        }
        break;
      case ' ':
      case '\t':
      case '\n':
        // ignore whitespace
        break;
      default:
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Unrecognized Regex option ", std::string_view(&option, 1)));
    }
  }
}

void ParseRegexOptions(const Value& options_str, RE2::Options& target,
                       bool* global_replace, bool* no_match_returns_input) {
  if (options_str.IsNull()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                    ERR_MSG("Regex options field must not be NULL"));
  }
  if (options_str.type().id() != LogicalTypeId::VARCHAR) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Regex options field must be a string"));
  }
  ParseRegexOptions(StringValue::Get(options_str), target, global_replace,
                    no_match_returns_input);
}

void ParseGroupNameList(const std::string& function_name, const Value& list_val,
                        const std::string& pattern_string,
                        RE2::Options& options, bool require_constant_pattern,
                        std::vector<std::string>& out_names,
                        child_list_t<LogicalType>& out_struct_children) {
  if (list_val.IsNull() || list_val.type().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Group specification must be a non-NULL LIST"));
  }
  auto& children = ListValue::GetChildren(list_val);
  if (children.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                    ERR_MSG("Group name list must be non-empty"));
  }
  identifier_set_t name_set;
  for (auto& child : children) {
    if (child.IsNull()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("NULL group name in ", function_name));
    }
    auto name = child.ToString();
    if (name_set.find(name) != name_set.end()) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_DUPLICATE_COLUMN),
        ERR_MSG("Duplicate group name '", name, "' in ", function_name));
    }
    name_set.insert(Identifier(name));
    out_names.push_back(name);
    out_struct_children.emplace_back(name, LogicalType::VARCHAR);
  }
  if (require_constant_pattern) {
    re2::StringPiece const_piece(pattern_string.c_str(), pattern_string.size());
    RE2 constant_re(const_piece, options);
    auto group_cnt = constant_re.NumberOfCapturingGroups();
    if (group_cnt == -1) {
      ThrowPatternError(constant_re);
    }
    if ((idx_t)group_cnt < out_names.size()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Not enough capturing groups (", group_cnt,
                              ") for provided names (", out_names.size(), ")"));
    }
  }
}

// Advance exactly one UTF-8 codepoint starting at 'base'. Falls back to single
// byte on invalid lead. Does not do a full validation of UTF-8 sequence,
// assumes input is mostly valid UTF-8.
idx_t AdvanceOneUTF8Basic(const re2::StringPiece& input, idx_t base) {
  if (base >= input.length()) {
    return 1;  // Out of bounds, just advance one byte
  }
  const idx_t char_len =
    irs::utf8_utils::ClassifyLead(static_cast<uint8_t>(input[base])).claimed;
  if (base + char_len > input.length()) {
    return 1;
  }
  return char_len;
}

idx_t SearchStart(const re2::StringPiece& input, int64_t start) {
  const auto skipped = static_cast<idx_t>(start - 1);
  const auto position =
    Utf8CharacterOffset(input.data(), input.size(), skipped);
  const bool behind_end = position == input.size() &&
                          Utf8CharacterCount(input.data(), position) < skipped;
  return position + behind_end;
}

void CheckAtLeast(std::string_view parameter, int64_t value, int64_t least) {
  if (value < least) [[unlikely]] {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
      ERR_MSG("invalid value for parameter \"", parameter, "\": ", value));
  }
}

void VerifyUTF8Result(const char* data, idx_t size) {
  if (!irs::utf8_utils::IsValid(data, size)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
                    ERR_MSG("Regular expression result is not valid UTF-8 - "
                            "\\C matched part of a character"));
  }
}

void VerifyUTF8Result(const re2::RE2& pattern, const char* data, idx_t size) {
  if (pattern.SplitsRunes()) {
    VerifyUTF8Result(data, size);
  }
}

void ThrowPatternError(const re2::RE2& pattern) {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_REGULAR_EXPRESSION),
                  ERR_MSG("invalid regular expression: ", pattern.error()));
}

}  // namespace regexp_util

RegexPatternCache::RegexPatternCache(re2::RE2::Options options_p)
  : options(options_p) {
  entries.reserve(CAPACITY);
}

re2::RE2& RegexPatternCache::Get(re2::StringPiece pattern) {
  const auto matches = [&](const std::string& key) {
    return key.size() == pattern.size() &&
           memcmp(key.data(), pattern.data(), pattern.size()) == 0;
  };
  if (last_used < entries.size() && matches(entries[last_used].first)) {
    return *entries[last_used].second;
  }
  for (idx_t i = 0; i < entries.size(); i++) {
    if (matches(entries[i].first)) {
      last_used = i;
      return *entries[i].second;
    }
  }
  auto re = std::make_unique<re2::RE2>(pattern, options);
  if (!re->ok()) {
    regexp_util::ThrowPatternError(*re);
  }
  std::string key(pattern.data(), pattern.size());
  if (entries.size() < CAPACITY) {
    entries.emplace_back(std::move(key), std::move(re));
    last_used = entries.size() - 1;
  } else {
    last_used = next_replaced;
    next_replaced = (next_replaced + 1) % CAPACITY;
    entries[last_used] = {std::move(key), std::move(re)};
  }
  return *entries[last_used].second;
}

std::optional<RegexLiteral> RegexLiteral::FromPattern(const re2::RE2& pattern) {
  const auto regexp = pattern.Regexp();
  std::span<re2::Regexp* const> parts(&regexp, 1);
  if (regexp->op() == re2::kRegexpConcat) {
    parts = {regexp->sub(), static_cast<size_t>(regexp->nsub())};
  }
  const bool at_start = parts.front()->op() == re2::kRegexpBeginText;
  parts = parts.subspan(at_start);
  const bool at_end =
    !parts.empty() && parts.back()->op() == re2::kRegexpEndText;
  parts = parts.first(parts.size() - at_end);
  if (parts.size() != 1 ||
      (parts[0]->parse_flags() & re2::Regexp::FoldCase) != 0) {
    return std::nullopt;
  }
  std::string text;
  const auto append = [&](re2::Rune rune) {
    irs::utf8_utils::AppendChar32(text, static_cast<uint32_t>(rune));
  };
  if (parts[0]->op() == re2::kRegexpLiteral) {
    append(parts[0]->rune());
  } else if (parts[0]->op() == re2::kRegexpLiteralString) {
    std::for_each_n(parts[0]->runes(), parts[0]->nrunes(), append);
  } else {
    return std::nullopt;
  }
  return RegexLiteral(std::move(text), at_start, at_end);
}

bool RegexLiteral::MatchAt(const re2::StringPiece& input, idx_t found,
                           idx_t& position, re2::StringPiece& match) const {
  if ((at_start && found != 0) ||
      !segment.At<false>(const_data_ptr_cast(input.data()) + found)) {
    return false;
  }
  match = input.substr(found, size);
  position = found + size;
  return true;
}

RegexRowPattern::RegexRowPattern(ExpressionState& state) {
  auto& local = *ExecuteFunctionState::GetFunctionState(state);
  if (downCast<RegexpBaseBindData>(
        *downCast<BoundFunctionExpression>(state.expr).BindInfo())
        .constant_pattern) {
    auto& regex = downCast<RegexLocalState>(local);
    constant = &regex.constant_pattern;
    literal = regex.literal ? &*regex.literal : nullptr;
  } else {
    cache = &downCast<RegexPatternCacheState>(local).cache;
  }
}

}  // namespace duckdb
