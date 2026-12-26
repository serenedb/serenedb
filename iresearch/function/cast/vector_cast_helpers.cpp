////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/function/cast/vector_cast_helpers.hpp"

#include <absl/strings/match.h>

#include "iresearch/common/typedefs.hpp"
#include "iresearch/formats/array_tokenizer.hpp"
#include "iresearch/formats/byte_escaper.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"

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

struct CountPartOperation {
  idx_t count = 0;

  bool HandleKey(const char* buf, idx_t start_pos, idx_t pos) {
    count++;
    return true;
  }
  void HandleValue(const char* buf, idx_t start_pos, idx_t pos) { count++; }
};

static const ByteSet NESTED_TEXT_SPECIALS("\\'\"[]{}()");

template<bool RESPECT_SCOPES = true>
static string_t HandleString(Vector& vec, const char* buf, idx_t start,
                             idx_t end) {
  D_ASSERT(start <= end);
  const std::string_view text(buf + start, end - start);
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

// ------- LIST SPLIT -------
struct SplitStringListOperation {
 public:
  SplitStringListOperation(string_t* child_data, idx_t& entry_count,
                           Vector& child)
    : child_data(child_data), entry_count(entry_count), child(child) {}

 public:
  void HandleValue(const char* buf, idx_t start, idx_t end) {
    if (IsNull(buf, start, end)) {
      FlatVector::SetNull(child, entry_count, true);
      entry_count++;
      return;
    }
    child_data[entry_count] = HandleString(child, buf, start, end);
    entry_count++;
  }

 private:
  string_t* child_data;
  idx_t& entry_count;
  Vector& child;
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
                                         string_t* child_data,
                                         idx_t& child_start, Vector& child,
                                         const CastParameters& parameters) {
  SplitStringListOperation state(child_data, child_start, child);
  return SplitStringListInternal<SplitStringListOperation, false>(
    input, ',', state, parameters);
}

bool VectorStringToList::SplitStringList(const string_t& input,
                                         char array_delimiter,
                                         string_t* child_data,
                                         idx_t& child_start, Vector& child,
                                         const CastParameters& parameters) {
  SplitStringListOperation state(child_data, child_start, child);
  return SplitStringListInternal<SplitStringListOperation, true>(
    input, array_delimiter, state, parameters);
}

idx_t VectorStringToList::CountPartsList(const string_t& input,
                                         const CastParameters& parameters) {
  CountPartOperation state;
  SplitStringListInternal<CountPartOperation, false>(input, ',', state,
                                                     parameters);
  return state.count;
}

idx_t VectorStringToList::CountPartsList(const string_t& input,
                                         char array_delimiter,
                                         const CastParameters& parameters) {
  CountPartOperation state;
  SplitStringListInternal<CountPartOperation, true>(input, array_delimiter,
                                                    state, parameters);
  return state.count;
}

// ------- MAP SPLIT -------
struct SplitStringMapOperation {
  SplitStringMapOperation(string_t* child_key_data, string_t* child_val_data,
                          idx_t& child_start, Vector& varchar_key,
                          Vector& varchar_val)
    : child_key_data(child_key_data),
      child_val_data(child_val_data),
      child_start(child_start),
      varchar_key(varchar_key),
      varchar_val(varchar_val) {}

  string_t* child_key_data;
  string_t* child_val_data;
  idx_t& child_start;
  Vector& varchar_key;
  Vector& varchar_val;

  bool HandleKey(const char* buf, idx_t start_pos, idx_t pos) {
    if (IsNull(buf, start_pos, pos)) {
      FlatVector::SetNull(varchar_val, child_start, true);
      FlatVector::SetNull(varchar_key, child_start, true);
      child_start++;
      return false;
    }
    child_key_data[child_start] =
      HandleString(varchar_key, buf, start_pos, pos);
    return true;
  }

  void HandleValue(const char* buf, idx_t start_pos, idx_t pos) {
    if (IsNull(buf, start_pos, pos)) {
      FlatVector::SetNull(varchar_val, child_start, true);
      child_start++;
      return;
    }
    child_val_data[child_start] =
      HandleString(varchar_val, buf, start_pos, pos);
    child_start++;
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

bool VectorStringToMap::SplitStringMap(const string_t& input,
                                       string_t* child_key_data,
                                       string_t* child_val_data,
                                       idx_t& child_start, Vector& varchar_key,
                                       Vector& varchar_val,
                                       const CastParameters& parameters) {
  SplitStringMapOperation state(child_key_data, child_val_data, child_start,
                                varchar_key, varchar_val);
  return SplitStringMapInternal<SplitStringMapOperation>(input, state,
                                                         parameters);
}

idx_t VectorStringToMap::CountPartsMap(const string_t& input,
                                       const CastParameters& parameters) {
  CountPartOperation state;
  SplitStringMapInternal<CountPartOperation>(input, state, parameters);
  return state.count;
}

// ------- STRUCT SPLIT -------
StructFieldNames::StructFieldNames(const LogicalType& type) {
  if (type.id() == LogicalTypeId::TUPLE) {
    return;
  }
  const auto& fields = StructType::GetChildTypes(type);
  for (idx_t field_idx = 0; field_idx < fields.size(); field_idx++) {
    const auto& name = fields[field_idx].first.GetIdentifierName();
    exact.insert({name, field_idx});
    folded.emplace(name, field_idx);
  }
}

optional_idx StructFieldNames::FindFolded(const string_t& name) const {
  const auto same = folded.find(name.AsView());
  return same != folded.end() ? optional_idx(same->second) : optional_idx();
}

bool VectorStringToStruct::SplitStruct(
  const string_t& input, std::vector<Vector>& varchar_vectors, idx_t& row_idx,
  const StructFieldNames& names, Vector& key_strings,
  std::vector<std::reference_wrapper<ValidityMask>>& child_masks) {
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
      const auto field = names.exact.find(name);
      if (field == names.exact.end()) [[unlikely]] {
        named = names.FindFolded(name);
        return named.IsValid();
      }
      named = field->second;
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
