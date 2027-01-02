////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/vector/selection.hpp"

namespace irs {

class SeenIds {
 public:
  static constexpr size_t kWordIds = 64;

  void Reset(size_t ids) { Reset(ids, ids); }

  void Reset(size_t ids, size_t possible_ids) {
    const auto flags =
      duckdb::AlignValue<size_t, kWordIds>(std::max<size_t>(ids, 1));
    if (flags > _capacity) {
      _flags = std::make_unique_for_overwrite<bool[]>(flags);
      _capacity = flags;
    }
    std::fill_n(_flags.get(), flags, false);
    _missing = possible_ids;
    _fits_word = ids <= kWordIds;
    _finds_few = false;
  }

  bool Has(size_t id) const { return _flags[id]; }

  bool Add(size_t id) {
    const bool is_new = !_flags[id];
    _flags[id] = true;
    _missing -= is_new;
    return is_new;
  }

  size_t Add(std::span<const uintptr_t> ids, duckdb::SelectionVector& found) {
    return AddRows(
      0, ids.size(), [ids](size_t row) { return ids[row]; }, found);
  }

  size_t Add(const duckdb::SelectionVector& ids, size_t begin, size_t end,
             duckdb::SelectionVector& found) {
    if (!ids.IsSet()) {
      return AddRows(begin, end, std::identity{}, found);
    }
    return AddRows(
      begin, end, [rows = ids.data()](size_t row) { return rows[row]; }, found);
  }

  void Merge(const SeenIds& other, size_t begin, size_t end) {
    for (size_t id = begin; id < end; ++id) {
      _flags[id] |= other._flags[id];
    }
  }

  template<typename Visit>
  size_t VisitWhile(size_t begin, size_t end, Visit&& visit) const {
    for (size_t first = begin / kWordIds * kWordIds; first < end;
         first += kWordIds) {
      auto ids = WordAt(first);
      if (first < begin) {
        ids &= HeadMask(begin);
      }
      for (; ids != 0; ids = PopBit(ids)) {
        const auto id = first + static_cast<size_t>(std::countr_zero(ids));
        if (id >= end || !visit(id)) {
          return id;
        }
      }
    }
    return end;
  }

 private:
  static constexpr size_t kStep = 256;
  static constexpr size_t kFewIds = kStep / 16;

  uint64_t WordAt(size_t first) const {
    using Flags = simd::Vec<uint8_t, kWordIds>;
    const auto* flags = reinterpret_cast<const uint8_t*>(_flags.get());
    return simd::MoveMask(simd::Load<Flags>(flags + first) != 0);
  }

  template<typename IdAt>
  bool WordHasAll(size_t begin, size_t end, const IdAt& id_at) const {
    uint64_t ids = 0;
    for (size_t row = begin; row < end; ++row) {
      ids |= uint64_t{1} << id_at(row);
    }
    return (ids & ~WordAt(0)) == 0;
  }

  template<typename IdAt>
  size_t AddRows(size_t begin, size_t end, const IdAt& id_at,
                 duckdb::SelectionVector& found) {
    auto* const flags = _flags.get();
    duckdb::idx_t found_count = 0;
    for (; begin < end && found_count != _missing; begin += kStep) {
      const auto step_end = std::min(begin + kStep, end);
      if (_fits_word && WordHasAll(begin, step_end, id_at)) {
        continue;
      }
      const auto before = found_count;
      if (_finds_few) {
        for (size_t row = begin; row < step_end; ++row) {
          const size_t id = id_at(row);
          if (!flags[id]) [[unlikely]] {
            flags[id] = true;
            found.set_index(found_count++, id);
          }
        }
      } else {
        for (size_t row = begin; row < step_end; ++row) {
          const size_t id = id_at(row);
          found.AppendIf(found_count, id, !flags[id]);
          flags[id] = true;
        }
      }
      _finds_few = found_count - before < kFewIds;
    }
    _missing -= found_count;
    return found_count;
  }

  std::unique_ptr<bool[]> _flags;
  size_t _capacity = 0;
  size_t _missing = 0;
  bool _fits_word = false;
  bool _finds_few = false;
};

}  // namespace irs
