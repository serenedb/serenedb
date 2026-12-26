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

#pragma once

#include "iresearch/common/string_map_set.hpp"
#include "iresearch/common/types/vector.hpp"
#include "iresearch/common/vector/flat_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"

namespace duckdb {

enum class MapInvalidReason : uint8_t {
  VALID,
  NULL_KEY,
  DUPLICATE_KEY,
  NOT_ALIGNED,
  INVALID_PARAMS,
};

struct MapVector {
  static const Vector& GetKeys(const Vector& vector);
  static const Vector& GetValues(const Vector& vector);
  static Vector& GetKeys(Vector& vector);
  static Vector& GetValues(Vector& vector);
  static void CreateKeySortKeys(const Vector& keys, Vector& result);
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
  VectorIterator<list_entry_t> entries;
  const Vector& keys;
  VectorValidityIterator key_validity;
  std::unique_ptr<Vector> sort_key_data;
  std::unique_ptr<VectorIterator<string_t>> sort_keys;
  irs::containers::FlatHashSet<string_t, StringHash> seen;
};

}  // namespace duckdb
