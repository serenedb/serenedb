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

#include <cstring>
#include <string_view>

#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/types/cast/function_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/string/byte_escaper.hpp"
#include "iresearch/utils/typedefs.hpp"

namespace duckdb {

NestedChildText VectorCastHelpers::BindChildText(BindCastInput& input,
                                                 const LogicalType& type) {
  if (!type.IsNested()) {
    return {CalculateEscapedStringLength<false>, WriteEscapedString<false>};
  }
  if (type.IsNamed() &&
      input.function_set.HasExactRegisteredCast(type, LogicalType::VARCHAR)) {
    return {CalculateOwnTextLength, WriteEscapedString<false>};
  }
  return {CalculateStringLength, WriteString};
}

namespace {

bool IsNull(std::string_view text) {
  return absl::EqualsIgnoreCase(text, "null");
}

template<bool RespectScopes = true>
string_t HandleString(Vector& vec, std::string_view text) {
  const auto quote = FindSpecial(text, 0, MatchAny('\'', '"'));
  if (quote == text.size()) {
    return string_t{text};
  }
  if (quote == 0 && text.back() == text.front() &&
      FindSpecial(text, 1, MatchAny(text.front(), '\\')) + 1 == text.size()) {
    return string_t{text.substr(1, text.size() - 2)};
  }

  string_t result;
  char* out = nullptr;
  idx_t from = 0;
  char quoted = '\0';
  const auto match = MatchAny('\\', '\'', '"', '[', '{', '(');
  ForEachSpecial(text, match, [&](idx_t at) -> idx_t {
    const char c = text[at];
    idx_t next = at + 1;
    if (c == '\\') {
      if (!quoted &&
          (next == text.size() || (text[next] != '\'' && text[next] != '"'))) {
        return next;
      }
      ++next;
    } else if (c == '\'' || c == '"') {
      if (quoted && quoted != c) {
        return next;
      }
      quoted = quoted ? '\0' : c;
    } else if (RespectScopes && !quoted) {
      return DuckDBListGrammar::SkipGroup<false>(text, at);
    } else {
      return next;
    }

    if (!out) {
      result = StringVector::EmptyString(vec, text.size());
      out = result.GetDataWriteable();
    }
    memcpy(out, text.data() + from, at - from);
    out += at - from;
    from = at + 1;
    return next;
  });

  if (!out) {
    return string_t{text};
  }
  const auto tail = text.size() - from;
  memcpy(out, text.data() + from, tail);
  result.SetSizeAndFinalize(
    UnsafeNumericCast<uint32_t>(out - result.GetDataWriteable() + tail),
    text.size());
  return result;
}

string_t* ReserveParts(Vector& vec, idx_t capacity) {
  vec.Reserve(capacity);
  return FlatVector::GetDataMutable<string_t>(vec);
}

void StorePart(Vector& child, string_t* data, idx_t entry,
               std::string_view part) {
  if (IsNull(part)) {
    FlatVector::SetNull(child, entry, true);
  } else {
    data[entry] = HandleString(child, part);
  }
}

}  // namespace

bool VectorStringToList::SplitStringList(const string_t& input,
                                         idx_t& child_end, Vector& child,
                                         const CastParameters& parameters,
                                         char array_delimiter) {
  auto* data = FlatVector::GetDataMutable<string_t>(child);
  auto capacity = child.Buffer().Capacity();
  return SplitDuckDBList(
    input.AsView(), array_delimiter,
    [&](std::string_view part) {
      if (child_end == capacity) [[unlikely]] {
        data = ReserveParts(child, child_end + 1);
        capacity = child.Buffer().Capacity();
      }
      StorePart(child, data, child_end++, part);
    },
    [&] { parameters.InterruptCheck(); });
}

bool VectorStringToArray::SplitStringArray(const string_t& input,
                                           idx_t child_begin, idx_t array_size,
                                           idx_t& elements, Vector& child,
                                           const CastParameters& parameters) {
  auto* data = FlatVector::GetDataMutable<string_t>(child);
  return SplitDuckDBList(
    input.AsView(), ',',
    [&](std::string_view part) {
      const auto entry = elements++;
      if (entry < array_size) {
        StorePart(child, data, child_begin + entry, part);
      }
    },
    [&] { parameters.InterruptCheck(); });
}

bool VectorStringToMap::SplitStringMap(const string_t& input, idx_t& child_end,
                                       Vector& varchar_key, Vector& varchar_val,
                                       const CastParameters& parameters) {
  auto* keys = FlatVector::GetDataMutable<string_t>(varchar_key);
  auto* values = FlatVector::GetDataMutable<string_t>(varchar_val);
  auto capacity = varchar_key.Buffer().Capacity();
  SDB_ASSERT(capacity == varchar_val.Buffer().Capacity());
  return SplitDuckDBMap(
    input.AsView(),
    [&](std::string_view key) {
      if (child_end == capacity) [[unlikely]] {
        keys = ReserveParts(varchar_key, child_end + 1);
        values = ReserveParts(varchar_val, child_end + 1);
        capacity = varchar_key.Buffer().Capacity();
      }
      if (IsNull(key)) {
        FlatVector::SetNull(varchar_val, child_end, true);
        FlatVector::SetNull(varchar_key, child_end, true);
        ++child_end;
        return false;
      }
      keys[child_end] = HandleString(varchar_key, key);
      return true;
    },
    [&](std::string_view value) {
      StorePart(varchar_val, values, child_end++, value);
    },
    [&] { parameters.InterruptCheck(); });
}

bool VectorStringToStruct::SplitStruct(
  const string_t& input, std::span<Vector> varchar_vectors, idx_t& row_idx,
  string_map_t<idx_t>& child_names, Vector& key_strings,
  std::span<const std::reference_wrapper<ValidityMask>> child_masks) {
  optional_idx named;
  idx_t next_child = 0;
  return SplitDuckDBStruct(
    input.AsView(),
    [&](std::string_view key) {
      if (IsNull(key)) {
        return false;
      }
      const auto it = child_names.find(HandleString<false>(key_strings, key));
      if (it == child_names.end()) {
        return false;
      }
      named = it->second;
      return true;
    },
    [&](std::string_view value) {
      idx_t child_idx;
      if (named.IsValid()) {
        child_idx = named.GetIndex();
        named = optional_idx();
      } else if (next_child == child_masks.size()) {
        return false;
      } else {
        child_idx = next_child++;
      }
      auto& child_vec = varchar_vectors[child_idx];
      auto& child_mask = child_masks[child_idx].get();
      if (IsNull(value)) {
        child_mask.SetInvalid(row_idx);
      } else {
        FlatVector::GetDataMutable<string_t>(child_vec)[row_idx] =
          HandleString(child_vec, value);
        child_mask.SetValid(row_idx);
      }
      return true;
    });
}

}  // namespace duckdb
