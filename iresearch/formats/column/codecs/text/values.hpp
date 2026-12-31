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

#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/bytes/codec.hpp"
#include "iresearch/formats/column/codecs/compression_function.hpp"
#include "iresearch/formats/column/codecs/text/dedup_scratch.hpp"
#include "iresearch/formats/column/codecs/text/segment_rows.hpp"
#include "iresearch/formats/column/codecs/text/string_tuning.hpp"
#include "iresearch/index/column_info.hpp"
#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/tracked.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/memory/tracked.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs::text {

class Values final : public State {
 public:
  static constexpr StateId kId = StateId::TextValues;

  explicit Values(ColumnDataCheckpointData& data);
  Values(const Values&) = delete;
  Values& operator=(const Values&) = delete;

  uint64_t Rows() const noexcept { return codes.size(); }

  Features GetFeatures() const noexcept {
    const auto valid =
      static_cast<float>(std::max<uint64_t>(Rows() - null_count, 1));
    return {
      static_cast<float>(raw) / valid,
      static_cast<float>(distinct.size()) / valid,
      0.F,
    };
  }

  bool Repeats() const noexcept {
    const uint64_t null_values = null_count != 0 ? 1 : 0;
    return (distinct.size() + null_values) * kMinRepeat <= Rows();
  }

  uint64_t null_count = 0;
  uint64_t raw = 0;
  TrackedVector<duckdb::string_t> distinct;
  ScratchVector<uint32_t> codes;

 private:
  static constexpr uint64_t kMinRepeat = 2;
  static constexpr uint32_t kRowsTogether = 128;
  static constexpr uint64_t kFewestRows = 8192;
  static constexpr size_t kRecent = 2048;
  static constexpr uint64_t kMostMissed = 1024;

  using Distinct = TrackedVector<duckdb::string_t>;
  using Words = std::array<uint64_t, 2>;

  static constexpr Words kNoText{~uint64_t{0}, ~uint64_t{0}};

  struct Texts {
    uint64_t PlaceOf(uint64_t row) const noexcept {
      return sel ? sel[row] : row;
    }
    bool IsValid(uint64_t place) const noexcept {
      return validity[place / 64] >> (place % 64) & 1;
    }
    const duckdb::string_t& operator[](uint64_t row) const noexcept {
      return values[PlaceOf(row)];
    }

    const duckdb::string_t* values;
    const duckdb::sel_t* sel;
    const duckdb::validity_t* validity;
  };

  struct Hashed {
    const duckdb::string_t& value;
    size_t hash;
  };

  struct Recent {
    Words words;
    uint32_t code;
  };

  struct Runs {
    static constexpr uint32_t kNull = 0;
    static constexpr uint32_t kLast = 1;
    static constexpr uint32_t kFirst = 2;

    std::array<uint32_t, kFirst + kRowsTogether> code_of;
    std::array<uint32_t, kRowsTogether + 1> begins;
    std::array<duckdb::string_t, kRowsTogether> fresh;
    std::array<uint32_t, kRowsTogether> fresh_runs;
    std::array<duckdb::hash_t, kRowsTogether> hashes;
  };

  void Add(const duckdb::Vector& input);
  template<bool kNulls>
  void AddRows(Texts texts, std::span<uint32_t> rows);
  template<bool kNulls>
  uint32_t SplitBySameBytes(Texts texts, uint64_t first,
                            std::span<uint32_t> run_of, Runs& runs);
  template<bool kNulls>
  uint32_t SplitByEqualTexts(Texts texts, uint64_t first,
                             std::span<uint32_t> run_of, Runs& runs);
  uint32_t CodeOf(const Hashed& key);
  Recent& RecentOf(const Words& words) noexcept;
  uint32_t RecentCode(const duckdb::string_t& text) noexcept;

  struct Hash {
    using is_transparent = void;

    size_t operator()(const Hashed& key) const noexcept { return key.hash; }

    size_t operator()(uint32_t code) const noexcept {
      return absl::StableHash((*distinct)[code - 1]);
    }

    const Distinct* distinct;
  };

  struct Eq {
    using is_transparent = void;

    bool operator()(uint32_t lhs, uint32_t rhs) const noexcept;

    bool operator()(uint32_t code, const Hashed& key) const noexcept {
      return (*distinct)[code - 1] == key.value;
    }

    const Distinct* distinct;
  };

  TrackedFlatHashSet<uint32_t, Hash, Eq> _codes{0, Hash{&distinct},
                                                Eq{&distinct}};
  TrackedVector<Recent> _recent;
  uint64_t _found = 0;
  uint64_t _missed = 0;
  uint32_t _last_code = 0;
  const duckdb::string_t* _last = nullptr;
};

}  // namespace irs::codecs::text
