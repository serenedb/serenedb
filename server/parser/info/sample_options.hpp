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

#include <cstdint>
#include <magic_enum/magic_enum.hpp>
#include <memory>

#include "iresearch/types/value.hpp"
#include "iresearch/utils/optional_idx.hpp"

namespace duckdb {

class Deserializer;
class Serializer;

enum class SampleMethod : uint8_t {
  SYSTEM_SAMPLE = 0,
  BERNOULLI_SAMPLE = 1,
  RESERVOIR_SAMPLE = 2,
  INVALID = 255,
};

class SampleOptions {
 public:
  static constexpr uint64_t MAX_SAMPLE_ROWS = 1'000'000'000;

  explicit SampleOptions(int64_t seed = -1)
    : seed{seed < 0 ? optional_idx{}
                    : optional_idx{static_cast<uint64_t>(seed)}} {}

  bool operator==(const SampleOptions& other) const {
    return sample_size == other.sample_size &&
           is_percentage == other.is_percentage && method == other.method &&
           repeatable == other.repeatable && seed == other.seed &&
           sample_rate == other.sample_rate;
  }
  static bool Equals(const SampleOptions* a, const SampleOptions* b) {
    return a == b || (a && b && *a == *b);
  }

  std::unique_ptr<SampleOptions> Copy() const {
    return std::make_unique<SampleOptions>(*this);
  }
  bool DrawsSeed() const {
    return !repeatable &&
           (method == SampleMethod::RESERVOIR_SAMPLE || !is_percentage);
  }
  void SetSeed(uint64_t new_seed) { seed = new_seed; }
  int64_t GetSeed() const {
    return seed.IsValid() ? static_cast<int64_t>(seed.GetIndex()) : -1;
  }

  void Serialize(Serializer& serializer) const;
  static std::unique_ptr<SampleOptions> Deserialize(Deserializer& deserializer);
  void VerifySize(const Deserializer& deserializer) const;

  Value sample_size{0};
  optional_idx seed;
  double sample_rate = -1.0;
  bool is_percentage = false;
  bool repeatable = false;
  SampleMethod method = SampleMethod::INVALID;
};

}  // namespace duckdb

template<>
constexpr magic_enum::customize::customize_t
magic_enum::customize::enum_name<duckdb::SampleMethod>(
  duckdb::SampleMethod value) noexcept {
  switch (value) {
    case duckdb::SampleMethod::SYSTEM_SAMPLE:
      return "System";
    case duckdb::SampleMethod::BERNOULLI_SAMPLE:
      return "Bernoulli";
    case duckdb::SampleMethod::RESERVOIR_SAMPLE:
      return "Reservoir";
    default:
      return default_tag;
  }
}
