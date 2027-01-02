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

#include <absl/numeric/int128.h>

#include <cstddef>
#include <cstdint>
#include <optional>

#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/containers/row_keys.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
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
  IRS_NO_INLINE void MakeWords();
  bool AreDifferent(idx_t first, idx_t count);

  VectorIterator<list_entry_t> entries;
  const Vector& keys;
  VectorValidityIterator key_validity;
  const size_t words_per_key;
  irs::ScratchVector<uint64_t> key_words;
  irs::containers::RowKeys<uint64_t> row_words;
  irs::containers::RowKeys<absl::uint128> row_wide_words;
  MapKeyTexts key_texts;
  irs::containers::RowKeys<string_t> row_texts;
};

}  // namespace duckdb
