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

#include "iresearch/types/cast/array_tokenizer.hpp"
#include "iresearch/types/cast/function_set.hpp"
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

// ------- Helper functions for splitting string nested types  -------
static bool IsNull(const char* buf, idx_t pos, idx_t end_pos) {
  if (pos + 4 != end_pos) {
    return false;
  }
  return absl::EqualsIgnoreCase(std::string_view(buf + pos, 4), "null");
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
static string_t HandleString(Vector& vec, const char* buf, idx_t start,
                             idx_t end) {
  D_ASSERT(start <= end);
  const std::string_view text(buf + start, end - start);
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

static string_t* ReserveParts(Vector& vec, idx_t capacity) {
  vec.Reserve(capacity);
  return FlatVector::GetDataMutable<string_t>(vec);
}

// ------- LIST SPLIT -------
struct SplitStringListOperation {
 public:
  SplitStringListOperation(idx_t& entry_count, Vector& child)
    : entry_count(entry_count),
      child(child),
      child_data(FlatVector::GetDataMutable<string_t>(child)),
      capacity(child.Buffer().Capacity()) {}

 public:
  void HandleValue(const char* buf, idx_t start, idx_t end) {
    if (entry_count == capacity) [[unlikely]] {
      child_data = ReserveParts(child, entry_count + 1);
      capacity = child.Buffer().Capacity();
    }
    if (IsNull(buf, start, end)) {
      FlatVector::SetNull(child, entry_count, true);
    } else {
      child_data[entry_count] = HandleString(child, buf, start, end);
    }
    entry_count++;
  }

 private:
  idx_t& entry_count;
  Vector& child;
  string_t* child_data;
  idx_t capacity;
};

struct SplitStringArrayOperation {
  void HandleValue(const char* buf, idx_t start, idx_t end) {
    const idx_t entry = elements++;
    if (entry >= array_size) {
      return;
    }
    if (IsNull(buf, start, end)) {
      FlatVector::SetNull(child, child_begin + entry, true);
    } else {
      child_data[child_begin + entry] = HandleString(child, buf, start, end);
    }
  }

  idx_t child_begin;
  idx_t array_size;
  idx_t& elements;
  Vector& child;
  string_t* child_data;
};

template<typename OP, bool CUSTOM_DELIMITER>
static bool SplitStringListInternal(const string_t& input, char array_delimiter,
                                    OP& state,
                                    const CastParameters& parameters) {
  const char* buf = input.GetData();
  return SplitDuckDBList(
    std::string_view(buf, input.GetSize()),
    CUSTOM_DELIMITER ? array_delimiter : ',',
    [&](std::string_view element) {
      if (element.empty()) {
        state.HandleValue(buf, 0, 0);
        return;
      }
      const auto start = static_cast<idx_t>(element.data() - buf);
      state.HandleValue(buf, start, start + element.size());
    },
    [&] { parameters.InterruptCheck(); });
}

bool VectorStringToList::SplitStringList(const string_t& input,
                                         idx_t& child_end, Vector& child,
                                         const CastParameters& parameters) {
  SplitStringListOperation state(child_end, child);
  return SplitStringListInternal<SplitStringListOperation, false>(
    input, ',', state, parameters);
}

bool VectorStringToList::SplitStringList(const string_t& input,
                                         char array_delimiter, idx_t& child_end,
                                         Vector& child,
                                         const CastParameters& parameters) {
  SplitStringListOperation state(child_end, child);
  return SplitStringListInternal<SplitStringListOperation, true>(
    input, array_delimiter, state, parameters);
}

bool VectorStringToArray::SplitStringArray(const string_t& input,
                                           idx_t child_begin, idx_t array_size,
                                           idx_t& elements, Vector& child,
                                           const CastParameters& parameters) {
  SplitStringArrayOperation state{child_begin, array_size, elements, child,
                                  FlatVector::GetDataMutable<string_t>(child)};
  return SplitStringListInternal<SplitStringArrayOperation, false>(
    input, ',', state, parameters);
}

// ------- MAP SPLIT -------
struct SplitStringMapOperation {
  SplitStringMapOperation(idx_t& child_end, Vector& varchar_key,
                          Vector& varchar_val)
    : child_end(child_end),
      varchar_key(varchar_key),
      varchar_val(varchar_val),
      child_key_data(FlatVector::GetDataMutable<string_t>(varchar_key)),
      child_val_data(FlatVector::GetDataMutable<string_t>(varchar_val)),
      capacity(varchar_key.Buffer().Capacity()) {
    D_ASSERT(capacity == varchar_val.Buffer().Capacity());
  }

  idx_t& child_end;
  Vector& varchar_key;
  Vector& varchar_val;
  string_t* child_key_data;
  string_t* child_val_data;
  idx_t capacity;

  bool HandleKey(const char* buf, idx_t start_pos, idx_t pos) {
    if (child_end == capacity) [[unlikely]] {
      child_key_data = ReserveParts(varchar_key, child_end + 1);
      child_val_data = ReserveParts(varchar_val, child_end + 1);
      capacity = varchar_key.Buffer().Capacity();
    }
    if (IsNull(buf, start_pos, pos)) {
      FlatVector::SetNull(varchar_val, child_end, true);
      FlatVector::SetNull(varchar_key, child_end, true);
      child_end++;
      return false;
    }
    child_key_data[child_end] = HandleString(varchar_key, buf, start_pos, pos);
    return true;
  }

  void HandleValue(const char* buf, idx_t start_pos, idx_t pos) {
    if (IsNull(buf, start_pos, pos)) {
      FlatVector::SetNull(varchar_val, child_end, true);
    } else {
      child_val_data[child_end] =
        HandleString(varchar_val, buf, start_pos, pos);
    }
    child_end++;
  }
};

static void PartOffsets(const char* buf, std::string_view part, idx_t& start,
                        idx_t& end) {
  start = part.empty() ? 0 : static_cast<idx_t>(part.data() - buf);
  end = part.empty() ? 0 : start + part.size();
}

template<typename OP>
static bool SplitStringMapInternal(const string_t& input, OP& state,
                                   const CastParameters& parameters) {
  const char* buf = input.GetData();
  return SplitDuckDBMap(
    std::string_view(buf, input.GetSize()),
    [&](std::string_view key) {
      idx_t start;
      idx_t end;
      PartOffsets(buf, key, start, end);
      return state.HandleKey(buf, start, end);
    },
    [&](std::string_view value) {
      idx_t start;
      idx_t end;
      PartOffsets(buf, value, start, end);
      state.HandleValue(buf, start, end);
    },
    [&] { parameters.InterruptCheck(); });
}

bool VectorStringToMap::SplitStringMap(const string_t& input, idx_t& child_end,
                                       Vector& varchar_key, Vector& varchar_val,
                                       const CastParameters& parameters) {
  SplitStringMapOperation state(child_end, varchar_key, varchar_val);
  return SplitStringMapInternal<SplitStringMapOperation>(input, state,
                                                         parameters);
}

// ------- STRUCT SPLIT -------
optional_idx StructFieldNames::FindInAnyCase(const string_t& key) {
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

bool VectorStringToStruct::SplitStruct(
  const string_t& input, std::span<Vector> varchar_vectors, idx_t& row_idx,
  StructFieldNames& child_names, Vector& key_strings,
  std::span<const std::reference_wrapper<ValidityMask>> child_masks) {
  const char* buf = input.GetData();
  optional_idx named;
  idx_t next_child = 0;
  return SplitDuckDBStruct(
    std::string_view(buf, input.GetSize()),
    [&](std::string_view key) {
      idx_t start;
      idx_t end;
      PartOffsets(buf, key, start, end);
      if (IsNull(buf, start, end)) {
        return false;
      }
      const auto name = HandleString<false>(key_strings, buf, start, end);
      const auto it = child_names.exact.find(name);
      if (it == child_names.exact.end()) [[unlikely]] {
        named = child_names.FindInAnyCase(name);
        return named.IsValid();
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
      idx_t start;
      idx_t end;
      PartOffsets(buf, value, start, end);
      if (IsNull(buf, start, end)) {
        child_mask.SetInvalid(row_idx);
      } else {
        FlatVector::GetDataMutable<string_t>(child_vec)[row_idx] =
          HandleString(child_vec, buf, start, end);
        child_mask.SetValid(row_idx);
      }
      return true;
    });
}

}  // namespace duckdb
