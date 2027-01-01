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

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/row_keys.hpp"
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

class MapKeyTexts {
 public:
  explicit MapKeyTexts(const Vector& keys) : _keys{keys} {}

  IRS_FORCE_INLINE const VectorIterator<string_t>& Get() {
    if (!_texts) [[unlikely]] {
      Make();
    }
    return *_texts;
  }

 private:
  IRS_NO_INLINE void Make();

  const Vector& _keys;
  std::optional<Vector> _sort_keys;
  std::optional<VectorIterator<string_t>> _texts;
};

class MapValidityChecker {
 public:
  MapValidityChecker(const Vector& lists, const Vector& keys);

  MapInvalidReason CheckRow(idx_t row);

 private:
  VectorIterator<list_entry_t> entries;
  VectorValidityIterator key_validity;
  MapKeyTexts key_texts;
  irs::containers::RowKeys<string_t> row_keys;
};

}  // namespace duckdb
