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

#include <utility>

#include "iresearch/utils/error/exception.hpp"

namespace duckdb {

class optional_idx {
  static constexpr const idx_t INVALID_INDEX = idx_t(-1);

 public:
  optional_idx() : index(INVALID_INDEX) {}
  [[gnu::always_inline]] optional_idx(idx_t index)
    : index(index) {  // NOLINT: allow implicit conversion from idx_t
    if (index == INVALID_INDEX) [[unlikely]] {
      ThrowInvalidInitialization();
    }
  }

  static optional_idx Invalid() { return optional_idx(); }

  bool IsValid() const { return index != INVALID_INDEX; }

  void SetInvalid() { index = INVALID_INDEX; }

  [[gnu::always_inline]] idx_t GetIndex() const {
    if (index == INVALID_INDEX) [[unlikely]] {
      ThrowNotSet();
    }
    return index;
  }

  bool operator==(const optional_idx& rhs) const = default;

  template<typename H>
  friend H AbslHashValue(H state, const optional_idx& value) {
    return H::combine(std::move(state), value.index);
  }

 private:
  //! Kept out-of-line so that the throwing paths do not block inlining of the
  //! accessors
  [[noreturn]] static void ThrowInvalidInitialization();
  [[noreturn]] static void ThrowNotSet();

 private:
  idx_t index;
};

}  // namespace duckdb
