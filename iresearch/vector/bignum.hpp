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

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>

#include "iresearch/types/bignum.hpp"
#include "iresearch/types/bignum_t.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/memory/arena_allocator.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/unified_format.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace duckdb::bignum {

inline constexpr size_t kRunRows = 128;
inline constexpr size_t kRunWords = 16;
inline constexpr size_t kDivisorWords = kRunWords / 2;
inline constexpr size_t kDivisorDigits = 11;
inline constexpr uint32_t kRunBits = 64 * kRunWords - 1;
inline constexpr uint32_t kDivisorBits = 64 * kDivisorWords - 1;

using Column = std::array<uint64_t, kRunRows>;
using Digits = std::array<double, kRunRows>;

struct Results {
  alignas(ABSL_CACHELINE_SIZE) std::array<Column, kRunWords> words;
  alignas(ABSL_CACHELINE_SIZE) Column signs;
  uint32_t bits;
};

class Numbers {
 public:
  void Decode(std::span<const bignum_t> values, const ValidityMask& validity);
  void Gather(std::span<const sel_t> rows, uint64_t* out) const;

  size_t Words() const { return _words; }
  uint32_t Bits() const { return _bits; }
  bool HasLong() const { return _has_long; }

 private:
  irs::ScratchVector<uint64_t> _numbers;
  size_t _words = 1;
  uint32_t _bits = 0;
  bool _has_long = false;
};

class Addends {
 public:
  void Decode(std::span<const bignum_t> values, const ValidityMask& validity);
  void AddTo(ArenaAllocator& arena, Sum& sum, const sel_t* entries,
             const sel_t* rows, size_t count) const;

  bool HasLong() const { return _has_long; }

 private:
  irs::ScratchVector<uint64_t> _addends;
  size_t _per_number = 1;
  bool _has_long = false;
};

template<typename T>
class Stored {
 public:
  bool Decode(const Vector& vector, const UnifiedVectorFormat& format,
              size_t rows) {
    _is_new = false;
    if (!_dictionary.Enter(vector, rows)) {
      return false;
    }
    SDB_ASSERT(format.sel->IsSet());
    _is_decoded &= !_dictionary.IsNew();
    if (!_is_decoded && _dictionary.PaysOff()) {
      _entries.Decode(
        {UnifiedVectorFormat::GetData<bignum_t>(format), _dictionary.Size()},
        format.validity);
      _is_decoded = true;
      _is_new = true;
    }
    return _is_decoded;
  }

  const T& Entries() const { return _entries; }
  size_t Size() const { return _dictionary.Size(); }
  bool IsNew() const { return _is_new; }

 private:
  StoredDictionary _dictionary;
  T _entries;
  bool _is_decoded = false;
  bool _is_new = false;
};

class Operand {
 public:
  void Load(const bignum_t* values, const sel_t* rows, size_t begin,
            size_t count);
  void Load(const Numbers& numbers, std::span<const sel_t> rows);
  void Load(Results& results, size_t count);

  void LeaveOutLong(size_t count);

  std::span<const Column> Words() const {
    return std::span{_columns}.first(_words);
  }
  uint32_t Bits() const { return _bits; }
  bool HasLong() const { return _has_long; }
  bool IsZero(size_t row) const { return IsRepeated(row, 0); }
  bool IsLeftOut(size_t row) const { return IsRepeated(row, ~uint64_t{0}); }

 private:
  bool IsRepeated(size_t row, uint64_t word) const {
    return absl::c_all_of(
      Words(), [&](const Column& column) { return column[row] == word; });
  }

  alignas(ABSL_CACHELINE_SIZE) std::array<Column, kRunWords> _columns;
  size_t _words = 1;
  uint32_t _bits = 0;
  bool _has_long = false;
};

class Divisor {
 public:
  void Load(const Operand& value, size_t count);

  std::span<const Digits> NumberDigits() const {
    return std::span{_digits}.first(_size);
  }
  const Digits& Inverse() const { return _inverse; }
  const Column& Signs() const { return _signs; }
  uint32_t Bits() const { return _bits; }
  bool HasZero() const { return _has_zero; }

 private:
  alignas(ABSL_CACHELINE_SIZE) std::array<Digits, kDivisorDigits> _digits;
  alignas(ABSL_CACHELINE_SIZE) Digits _inverse;
  alignas(ABSL_CACHELINE_SIZE) Column _signs;
  size_t _size = 1;
  uint32_t _bits = 0;
  bool _has_zero = false;
};

void NegateRun(const Operand& value, size_t count, Results& results);
void AddRun(const Operand& left, const Operand& right, bool is_subtract,
            size_t count, Results& results);
void MultiplyRun(const Operand& left, const Operand& right, size_t count,
                 Results& results);
void DivideRun(const Operand& left, const Divisor& right, bool is_modulo,
               size_t count, Results& results);

void WriteRun(ArenaAllocator& arena, Results& results, size_t count,
              bignum_t* out);

void SumRun(ArenaAllocator& arena, const bignum_t* values, const sel_t* rows,
            size_t begin, size_t count, Sum& sum);

}  // namespace duckdb::bignum
