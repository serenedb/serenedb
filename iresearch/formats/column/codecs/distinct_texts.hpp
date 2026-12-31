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

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

#include "iresearch/formats/column/write_chunk.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/statistics/base.hpp"
#include "iresearch/types/statistics/writer.hpp"
#include "iresearch/types/string_type.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/validity_mask.hpp"
#include "iresearch/vector/vector.hpp"

namespace irs::codecs {

class DistinctTexts {
 public:
  DistinctTexts() = default;
  DistinctTexts(const DistinctTexts&) = delete;
  DistinctTexts& operator=(const DistinctTexts&) = delete;

  void Take(const duckdb::LogicalType& type, const WriteRows& rows);

  uint64_t Rows() const noexcept { return codes.size(); }
  duckdb::BaseStatistics Stats(const duckdb::LogicalType& type) const;

  uint64_t null_count = 0;
  uint64_t raw = 0;
  uint64_t distinct_bytes = 0;
  bool holds_ends = false;
  std::vector<duckdb::string_t> distinct;
  ScratchVector<uint32_t> codes;

 private:
  static constexpr uint32_t kRowsTogether = 128;
  static constexpr uint64_t kFewestRows = 8192;
  static constexpr size_t kRecent = 2048;
  static constexpr uint64_t kMostMissed = 1024;
  static constexpr uint32_t kUnseen = ~uint32_t{0};
  static constexpr uint64_t kEntriesPerRow = 4;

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

  struct Entry {
    uint32_t code = kUnseen;
    uint32_t size = 0;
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
  size_t AddEntries(std::span<const WriteChunk> chunks);
  template<bool kNulls>
  void AddRows(Texts texts, std::span<uint32_t> rows);
  template<bool kNulls>
  uint32_t SplitBySameBytes(Texts texts, uint64_t first,
                            std::span<uint32_t> run_of, Runs& runs);
  template<bool kNulls>
  uint32_t SplitByEqualTexts(Texts texts, uint64_t first,
                             std::span<uint32_t> run_of, Runs& runs);
  uint32_t CodeOf(const Hashed& key);
  void See(const Hashed& key);
  Recent& RecentOf(const Words& words) noexcept;
  uint32_t RecentCode(const duckdb::string_t& text) noexcept;

  struct Hash {
    using is_transparent = void;

    size_t operator()(const Hashed& key) const noexcept { return key.hash; }

    size_t operator()(uint32_t code) const noexcept {
      return (*hashes)[code - 1];
    }

    const std::vector<size_t>* hashes;
  };

  struct Eq {
    using is_transparent = void;

    bool operator()(uint32_t lhs, uint32_t rhs) const noexcept;

    bool operator()(uint32_t code, const Hashed& key) const noexcept {
      return (*distinct)[code - 1] == key.value;
    }

    const std::vector<duckdb::string_t>* distinct;
  };

  std::vector<size_t> _hashes;
  containers::FlatHashSet<uint32_t, Hash, Eq> _codes{0, Hash{&_hashes},
                                                     Eq{&distinct}};
  std::vector<Entry> _entries;
  duckdb::StatsWriter<duckdb::string_t> _stats{duckdb::LogicalType::VARCHAR};
  bool _is_varchar = true;
  std::vector<Recent> _recent;
  uint64_t _found = 0;
  uint64_t _missed = 0;
  uint32_t _last_code = 0;
  const duckdb::string_t* _last = nullptr;
};

}  // namespace irs::codecs
