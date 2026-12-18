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

#include <cstddef>
#include <cstdint>
#include <span>
#include <utility>
#include <vector>

#include "iresearch/utils/assert.hpp"
#include "iresearch/utils/type_limits.hpp"

namespace irs {

inline constexpr size_t kSortedMergeInputsMax = 1024;

inline constexpr uint64_t kMergeDocsMax =
  doc_limits::eof() - doc_limits::min() - (uint64_t{1} << 16);

class MergeOrder {
 public:
  class InputIds {
   public:
    InputIds(std::span<const uint8_t> narrow,
             std::span<const uint16_t> wide) noexcept
      : _narrow{narrow}, _wide{wide} {}

    size_t operator[](uint64_t row) const noexcept {
      return _wide.empty() ? _narrow[row] : _wide[row];
    }

    uint64_t size() const noexcept { return _narrow.size() + _wide.size(); }

   private:
    std::span<const uint8_t> _narrow;
    std::span<const uint16_t> _wide;
  };

  MergeOrder(size_t inputs, uint64_t rows);

  static uint64_t InputIdBytes(size_t inputs) noexcept {
    return inputs > kNarrowInputs ? sizeof(uint16_t) : sizeof(uint8_t);
  }

  void Set(uint64_t row, size_t input) noexcept {
    if (_wide.empty()) {
      _narrow[row] = static_cast<uint8_t>(input);
    } else {
      _wide[row] = static_cast<uint16_t>(input);
    }
  }

  bool FinishStep();

  uint64_t Rows() const noexcept { return _narrow.size() + _wide.size(); }

  InputIds Inputs() const noexcept { return {_narrow, _wide}; }

  void SetPermutation(std::vector<uint32_t>&& permutation) noexcept {
    SDB_ASSERT(permutation.size() == Rows());
    _permutation = std::move(permutation);
  }

  bool Permuted() const noexcept { return !_permutation.empty(); }

  std::span<const uint32_t> Permutation() const noexcept {
    return _permutation;
  }

  void LiveRowsBefore(uint64_t row, std::span<uint64_t> live) const;

 private:
  static constexpr uint64_t kCheckpointRows = uint64_t{1} << 16;
  static constexpr size_t kNarrowInputs = size_t{1} << 8;

  std::vector<uint8_t> _narrow;
  std::vector<uint16_t> _wide;
  std::vector<uint32_t> _permutation;
  std::vector<uint64_t> _checkpoints;
  std::vector<uint64_t> _live;
  uint64_t _counted = 0;
  size_t _inputs = 0;
};

}  // namespace irs
