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

MapValidityChecker::MapValidityChecker(const Vector& lists, const Vector& keys)
  : entries(lists.Values<list_entry_t>()),
    keys(keys),
    key_validity(keys.Validity()) {}

const VectorIterator<string_t>& MapValidityChecker::KeyTexts() {
  if (!key_texts) {
    if (keys.GetType().InternalType() == PhysicalType::VARCHAR) {
      key_texts.emplace(keys);
    } else {
      sort_keys.emplace(LogicalType::BLOB, keys.size());
      CreateSortKeyHelpers::CreateSortKey(keys, OrderModifiers(), *sort_keys);
      key_texts.emplace(*sort_keys);
    }
  }
  return *key_texts;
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
  const auto unless_duplicate =
    valid == length ? MapInvalidReason::VALID : MapInvalidReason::NULL_KEY;
  if (valid < 2) {
    return unless_duplicate;
  }
  const auto& texts = KeyTexts();
  if (valid <= SMALL_MAP) {
    for (idx_t i = 1; i < valid; i++) {
      const string_t key = texts[offset + i].GetValue();
      for (idx_t j = 0; j < i; j++) {
        if (texts[offset + j].GetValue() == key) {
          return MapInvalidReason::DUPLICATE_KEY;
        }
      }
    }
    return unless_duplicate;
  }
  seen.clear();
  for (idx_t i = 0; i < valid; i++) {
    if (!seen.insert(texts[offset + i].GetValue()).second) {
      return MapInvalidReason::DUPLICATE_KEY;
    }
  }
  return unless_duplicate;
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
