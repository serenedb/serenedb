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
#include <memory>
#include <span>
#include <string>

#include "iresearch/utils/encoding/numbers.hpp"
#include "iresearch/utils/encoding/shared_index.hpp"

namespace irs::encoding {

inline constexpr double kSizeOnly = 1e9;

struct NumberConfig {
  double bit_price = 0.3;
  double slack = 1.05;
  size_t sampled_blocks = 2;
  bool looks_twice = false;
  uint32_t off = 0;

  bool Allows(NumberKind kind) const noexcept {
    return (off >> static_cast<unsigned>(kind) & 1) == 0;
  }
};

inline constexpr NumberConfig kCompactNumbers{
  .bit_price = kSizeOnly,
  .slack = 1.05,
  .sampled_blocks = 4,
  .looks_twice = true,
};

using AnyRows = std::span<const uint8_t>;

template<typename U>
struct NumberInput {
  std::span<const U> values;
  AnyRows any;
  double any_bits = 0;
  bool floats = false;
  bool dense = false;
};

struct SourceNumbers {
  size_t offset;
  size_t width;
};

struct Written {
  double nanos = 0;
  bool holds_any = false;
};

class NumberWriter {
 public:
  explicit NumberWriter(const NumberConfig& config = {});
  ~NumberWriter();

  void Configure(const NumberConfig& config) noexcept;

  template<typename U>
  Written Write(const NumberInput<U>& input, Buffer& out);

  template<typename U>
  double Bits(std::span<const U> values, bool floats);

  template<typename U>
  void WriteGrouped(const GroupedValues<U>& grouped, const SharedIndex& index,
                    size_t rows, bool floats, Buffer& out);

  template<typename U>
  void WriteBeside(const SourceNumbers& source, const NumberInput<U>& distance,
                   Buffer& out);

  std::span<const uint64_t> Least() const noexcept;
  std::span<const uint64_t> Most() const noexcept;

  const std::string& Trace() const noexcept;

  void Traced(bool on) noexcept;

 private:
  struct State;
  std::unique_ptr<State> _state;
};

}  // namespace irs::encoding
