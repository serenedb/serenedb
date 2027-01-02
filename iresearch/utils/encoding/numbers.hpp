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

#include <absl/functional/function_ref.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <type_traits>
#include <utility>

#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/bin_table.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
#include "iresearch/utils/encoding/part_bytes.hpp"
#include "iresearch/utils/encoding/row_set.hpp"

namespace irs::encoding {

enum class NumberKind : uint8_t {
  Line,
  Packed,
  Delta,
  Bins,
  DeltaBins,
  Runs,
  Dictionary,
  Cut,
  Patch,
  Scale,
  Stride,
  Lists,
  RunsAt,
  Tuples,
  Decimal,
  Elsewhere,
};

enum class DictionaryUse : uint8_t {
  Sorted,
  Frequent,
  Clamped,
};

enum class DecimalForm : uint8_t {
  Powers,
  Divisor,
};

inline constexpr auto kPowers = [] {
  std::array<double, 23> powers{};
  double power = 1;
  for (auto& to : powers) {
    to = power;
    power *= 10;
  }
  return powers;
}();

inline constexpr std::array<double, 23> kInversePowers{
  1e0,   1e-1,  1e-2,  1e-3,  1e-4,  1e-5,  1e-6,  1e-7,
  1e-8,  1e-9,  1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15,
  1e-16, 1e-17, 1e-18, 1e-19, 1e-20, 1e-21, 1e-22};

struct DecimalStep {
  DecimalForm form = DecimalForm::Powers;
  uint8_t exponent = 0;
  uint8_t factor = 0;
  double divisor = 1;
};

template<typename F>
IRS_FORCE_INLINE F DecimalValue(const DecimalStep& step, double n) noexcept {
  if (step.form == DecimalForm::Divisor) {
    return static_cast<F>(n / step.divisor);
  }
  return static_cast<F>(n * kPowers[step.factor] *
                        kInversePowers[step.exponent]);
}

template<typename F>
IRS_FORCE_INLINE bool IsWhole(const DecimalStep& step, F value,
                              int64_t& n) noexcept {
  using Bits = std::conditional_t<sizeof(F) == 8, uint64_t, uint32_t>;
  constexpr double kRounds = 0x1.8p52;
  const auto wide = static_cast<double>(value);
  const double scaled =
    step.form == DecimalForm::Divisor
      ? wide * step.divisor
      : wide * kPowers[step.exponent] * kInversePowers[step.factor];
  const double rounded = scaled + kRounds;
  n = std::bit_cast<int64_t>(rounded) - std::bit_cast<int64_t>(kRounds);
  return (std::fabs(scaled) < 0x1p51) &
         (std::bit_cast<Bits>(DecimalValue<F>(step, rounded - kRounds)) ==
          std::bit_cast<Bits>(value));
}

template<typename U>
struct ValueRange {
  U least;
  U most;
};

constexpr uint64_t Ones(unsigned bits) noexcept {
  return bits == 0 ? 0 : ~uint64_t{0} >> (64 - bits);
}

template<typename U>
constexpr ValueRange<U> RangeUpTo(U least, unsigned __int128 rise,
                                  U bias) noexcept {
  constexpr U kMost = std::numeric_limits<U>::max();
  const U most =
    rise > static_cast<U>(kMost - least) ? kMost : static_cast<U>(least + rise);
  return {static_cast<U>(least + bias), static_cast<U>(most + bias)};
}

inline constexpr size_t kFewRows = kBlockRows / 8;
inline constexpr size_t kNearRoom = 32;

template<typename U>
using KeepValues =
  absl::FunctionRef<void(const U* values, size_t count, uint64_t* mask)>;

inline constexpr size_t kMostKeptRuns = kBlockRows / 4 + 1;

template<typename U>
struct KeptRuns {
  size_t size = 0;
  std::array<uint16_t, kMostKeptRuns> begin;
  std::array<uint16_t, kMostKeptRuns> end;
  std::array<U, kMostKeptRuns> values;
};

class NullSource {
 public:
  virtual void Nulls(size_t block, uint64_t* mask) { SDB_UNREACHABLE(); }

 protected:
  ~NullSource() = default;
};

template<typename U>
class Numbers : public NullSource {
 public:
  explicit Numbers(size_t size) noexcept : _size{size} {}
  virtual ~Numbers() = default;

  size_t Size() const noexcept { return _size; }

  virtual void Read(size_t block, U* out) = 0;

  virtual U At(size_t index) = 0;

  virtual size_t AloneRows() const noexcept { return 0; }

  virtual bool RandomAccess() const noexcept { return false; }

  bool ReadFew(size_t block, std::span<const uint16_t> rows, U* out) {
    SDB_ASSERT(rows.size() <= kFewRows);
    if (rows.size() > AloneRows()) {
      return ReadSome(block, rows, out);
    }
    for (size_t i = 0; i != rows.size(); ++i) {
      out[i] = At(block * kBlockRows + rows[i]);
    }
    return true;
  }

  virtual void Prefetch(size_t block, size_t row) const noexcept {}

  virtual bool Bounds(size_t block, ValueRange<U>& range) { return false; }

  virtual bool Within(size_t block, const ValueRange<U>& range,
                      uint64_t* mask) {
    return false;
  }

  virtual bool Filter(size_t block, uint64_t rows_to_judge, KeepValues<U> keep,
                      uint64_t* mask) {
    return false;
  }

  virtual bool FilterRuns(size_t block, KeepValues<U> keep, KeptRuns<U>& kept) {
    return false;
  }

  virtual ValueList List() const noexcept { return {}; }

  virtual void ReadList(U* out) { SDB_UNREACHABLE(); }

  virtual bool Usual(size_t block, U& usual) { return false; }

  virtual size_t Others(size_t block, uint64_t* places, U* values) {
    SDB_UNREACHABLE();
  }

  size_t Runs(size_t block, uint64_t* starts, U* values);

  virtual size_t SameUntil(size_t index) { return index + 1; }

  virtual void Describe(std::string& out) const = 0;

 private:
  virtual bool ReadSome(size_t block, std::span<const uint16_t> rows, U* out) {
    return false;
  }

  virtual size_t KnownRuns(size_t block, uint64_t* starts, U* values) {
    return 0;
  }

  size_t _size;
};

template<typename U>
using NumbersPtr = std::unique_ptr<Numbers<U>>;

template<typename U>
NumbersPtr<U> OpenNumbers(PartCursor& in, size_t size, U bias = 0);

template<typename U>
class NumberCursor {
 public:
  explicit NumberCursor(NumbersPtr<U> numbers) noexcept
    : _numbers{std::move(numbers)} {}

  Numbers<U>& operator*() const noexcept { return *_numbers; }

  Numbers<U>* operator->() const noexcept { return _numbers.get(); }

  const U* Block(size_t block) {
    if (block != _block) {
      if (!_room) {
        _room = std::make_unique_for_overwrite<Room>();
      }
      _numbers->Read(block, _room->values);
      _block = block;
    }
    return _room->values;
  }

  void Copy(size_t first, size_t count, U* out);

  const U* Range(size_t first, size_t count, U* room) {
    const size_t at = first % kBlockRows;
    if (count != 0 && at + count <= kBlockRows) {
      return Block(first / kBlockRows) + at;
    }
    Copy(first, count, room);
    return room;
  }

  const U* Near(size_t block, size_t first, size_t count, U* room) {
    SDB_ASSERT(count <= kNearRoom);
    if (block != _block) {
      uint16_t rows[kFewRows];
      for (size_t i = 0; i != count; ++i) {
        rows[i] = static_cast<uint16_t>(first + i);
      }
      if (_numbers->ReadFew(block, {rows, count}, room)) {
        return room;
      }
    }
    return Block(block) + first;
  }

  template<typename At, typename To>
  IRS_FORCE_INLINE void Pick(size_t block, size_t count, At at, To to) {
    if (block != _block && count <= kFewRows) {
      uint16_t rows[kFewRows];
      U values[kFewRows];
      for (size_t i = 0; i != count; ++i) {
        rows[i] = static_cast<uint16_t>(at(i));
      }
      if (_numbers->ReadFew(block, {rows, count}, values)) {
        for (size_t i = 0; i != count; ++i) {
          to(i, values[i]);
        }
        return;
      }
    }
    const U* const values = Block(block);
    for (size_t i = 0; i != count; ++i) {
      to(i, values[at(i)]);
    }
  }

 private:
  static constexpr size_t kNone = ~size_t{0};

  struct alignas(64) Room {
    U values[kBlockRows + kNearRoom];
  };

  NumbersPtr<U> _numbers;
  size_t _block = kNone;
  std::unique_ptr<Room> _room;
};

}  // namespace irs::encoding
