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

#include "iresearch/vector/map.hpp"

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/ordered_words.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {

Vector& MapVector::GetKeys(Vector& vector) {
  auto& entries = StructVector::GetEntries(ListVector::GetChildMutable(vector));
  D_ASSERT(entries.size() == 2);
  return entries[0];
}
Vector& MapVector::GetValues(Vector& vector) {
  auto& entries = StructVector::GetEntries(ListVector::GetChildMutable(vector));
  D_ASSERT(entries.size() == 2);
  return entries[1];
}

void MapKeyTexts::Make() {
  if (_keys.GetType().InternalType() == PhysicalType::VARCHAR) {
    _texts.emplace(_keys);
    return;
  }
  _sort_keys.emplace(LogicalType::BLOB, _keys.size());
  CreateSortKeyHelpers::CreateSortKey(_keys, OrderModifiers(), *_sort_keys);
  _texts.emplace(*_sort_keys);
}

MapValidityChecker::MapValidityChecker(const Vector& lists, const Vector& keys)
  : entries(lists.Values<list_entry_t>()),
    keys(keys),
    key_validity(keys.Validity()),
    words_per_key(keys.GetType().id() == LogicalTypeId::INTERVAL
                    ? 0
                    : irs::OrderedWordsOf(keys.GetType().InternalType())),
    key_texts(keys) {}

void MapValidityChecker::MakeWords() {
  key_words.resize(words_per_key * keys.size());
  irs::OrderedWords(keys, keys.size(), key_words.data());
}

IRS_FORCE_INLINE bool MapValidityChecker::AreDifferent(idx_t first,
                                                       idx_t count) {
  if (words_per_key == 0) {
    const auto& texts = key_texts.Get();
    return row_texts.AreDifferent(count,
                                  [&texts, first](idx_t i) -> const string_t& {
                                    return texts[first + i].GetValue();
                                  });
  }
  if (key_words.empty()) [[unlikely]] {
    MakeWords();
  }
  const uint64_t* const words = key_words.data() + first;
  if (words_per_key == 1) {
    return row_words.AreDifferent(count, [words](idx_t i) { return words[i]; });
  }
  const uint64_t* const low_words = words + keys.size();
  return row_wide_words.AreDifferent(count, [words, low_words](idx_t i) {
    return absl::MakeUint128(words[i], low_words[i]);
  });
}

MapInvalidReason MapValidityChecker::CheckRow(idx_t row) {
  const auto entry = entries[row];
  if (!entry.IsValid()) {
    return MapInvalidReason::VALID;
  }
  const auto [offset, length] = entry.GetValue();
  idx_t valid = 0;
  while (valid < length && key_validity.IsValid(offset + valid)) {
    valid++;
  }
  if (valid > 1 && !AreDifferent(offset, valid)) {
    return MapInvalidReason::DUPLICATE_KEY;
  }
  return valid == length ? MapInvalidReason::VALID : MapInvalidReason::NULL_KEY;
}

MapInvalidReason MapVector::CheckMapValidity(const Vector& map, idx_t count,
                                             const SelectionVector& sel) {
  D_ASSERT(map.GetType().id() == LogicalTypeId::MAP);
  if (map.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    count = std::min<idx_t>(count, 1);
  }
  MapValidityChecker checker(map, MapVector::GetKeys(map));
  for (idx_t row_idx = 0; row_idx < count; row_idx++) {
    auto reason = checker.CheckRow(sel.get_index(row_idx));
    if (reason != MapInvalidReason::VALID) {
      return reason;
    }
  }
  return MapInvalidReason::VALID;
}

void MapVector::MapConversionVerify(const Vector& vector, idx_t count) {
  auto reason = MapVector::CheckMapValidity(vector, count);
  EvalMapInvalidReason(reason);
}

void MapVector::EvalMapInvalidReason(MapInvalidReason reason) {
  switch (reason) {
    case MapInvalidReason::VALID:
      return;
    case MapInvalidReason::DUPLICATE_KEY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                      ERR_MSG("Map keys must be unique."));
    case MapInvalidReason::NULL_KEY:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                      ERR_MSG("Map keys can not be NULL."));
    case MapInvalidReason::NOT_ALIGNED:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("The map key list does not align with the map value list."));
    case MapInvalidReason::INVALID_PARAMS:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
        ERR_MSG("Invalid map argument(s). Valid map arguments are a list of "
                "key-value pairs (MAP {'key1': 'val1', ...}), two lists (MAP "
                "([1, 2], [10, 11])), or no arguments."));
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("MapInvalidReason not implemented"));
  }
}

}  // namespace duckdb
