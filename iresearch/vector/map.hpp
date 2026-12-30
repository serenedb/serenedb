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

#pragma once

#include <optional>

#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/containers/string_map_set.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/iterator.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb {

enum class MapInvalidReason : uint8_t {
  VALID,
  NULL_KEY,
  DUPLICATE_KEY,
  NOT_ALIGNED,
  INVALID_PARAMS,
};

struct MapVector {
  static const Vector& GetKeys(const Vector& vector) {
    return GetKeys((Vector&)vector);
  }
  static const Vector& GetValues(const Vector& vector) {
    return GetValues((Vector&)vector);
  }
  static Vector& GetKeys(Vector& vector);
  static Vector& GetValues(Vector& vector);
  static MapInvalidReason CheckMapValidity(
    const Vector& map, idx_t count,
    const SelectionVector& sel = *FlatVector::IncrementalSelectionVector());
  static void EvalMapInvalidReason(MapInvalidReason reason);
  static void MapConversionVerify(const Vector& vector, idx_t count);
};

class MapValidityChecker {
 public:
  MapValidityChecker(const Vector& lists, const Vector& keys);

  MapInvalidReason CheckRow(idx_t row);

 private:
  static constexpr idx_t SMALL_MAP = 8;

  const VectorIterator<string_t>& KeyTexts();

  VectorIterator<list_entry_t> entries;
  const Vector& keys;
  VectorValidityIterator key_validity;
  std::optional<Vector> sort_keys;
  std::optional<VectorIterator<string_t>> key_texts;
  irs::containers::FlatHashSet<string_t, StringHash> seen;
};

}  // namespace duckdb
