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
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "iresearch/utils/bits/bytes_io.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/debug/unreachable.hpp"
#include "iresearch/utils/encoding/bin_table.hpp"
#include "iresearch/utils/encoding/packed_line.hpp"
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
IRS_FORCE_INLINE F DecimalValue(const DecimalStep& step, int64_t n) noexcept {
  if (step.form == DecimalForm::Divisor) {
    return static_cast<F>(static_cast<double>(n) / step.divisor);
  }
  return static_cast<F>(static_cast<double>(n) * kPowers[step.factor] *
                        kInversePowers[step.exponent]);
}

inline constexpr size_t kBlockAlign = 64;

struct PartCursor {
  explicit PartCursor(const byte_type* part,
                      const byte_type* source = nullptr) noexcept
    : begin{part}, at{part}, source{source} {}

  PartCursor InSource() noexcept {
    SDB_ASSERT(source);
    PartCursor there{source};
    there.at += vread<uint64_t>(at);
    return there;
  }

  void Align() noexcept {
    const auto offset = static_cast<size_t>(at - begin);
    at = begin + (offset + kBlockAlign - 1) / kBlockAlign * kBlockAlign;
  }

  const byte_type* begin;
  const byte_type* at;
  const byte_type* source;
};

inline void Align(Buffer& out) {
  const size_t gap = -out.size() & (kBlockAlign - 1);
  std::fill_n(Grow(out, gap), gap, byte_type{0});
}

template<typename U>
struct ValueRange {
  U least;
  U most;
};

template<typename U>
using KeepValues =
  absl::FunctionRef<void(const U* values, size_t count, uint64_t* mask)>;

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

  virtual bool Bounds(size_t block, ValueRange<U>& range) { return false; }

  virtual bool Filter(size_t block, KeepValues<U> keep, uint64_t* mask) {
    return false;
  }

  virtual void Describe(std::string& out) const = 0;

 private:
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
      _numbers->Read(block, _values);
      _block = block;
    }
    return _values;
  }

  void Copy(size_t first, size_t count, U* out);

 private:
  static constexpr size_t kNone = ~size_t{0};

  NumbersPtr<U> _numbers;
  size_t _block = kNone;
  alignas(64) U _values[kBlockRows];
};

}  // namespace irs::encoding
