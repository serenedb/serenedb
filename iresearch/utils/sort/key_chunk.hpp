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
#include <vector>

#include "iresearch/types/logical_type.hpp"
#include "iresearch/utils/memory/default_init_allocator.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/utils/sort/key_plan.hpp"
#include "iresearch/utils/sort/keys.hpp"
#include "iresearch/vector/data_chunk.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"

namespace irs {

class alignas(2048) KeyChunk {
 public:
  static constexpr size_t kRows = 2048;

  KeyChunk(std::span<const duckdb::LogicalType> types,
           std::span<const duckdb::OrderModifiers> modifiers,
           std::span<const KeyRange> ranges, size_t capacity);

  KeyChunk(const KeyChunk&) = delete;
  KeyChunk& operator=(const KeyChunk&) = delete;

  static const KeyChunk& Of(uint64_t handle) {
    return *reinterpret_cast<const KeyChunk*>(handle & ~uint64_t{kRows - 1});
  }
  static size_t At(uint64_t handle) { return handle & (kRows - 1); }

  size_t Rows() const { return _keys.Rows(); }
  size_t Input() const { return _input; }
  uint64_t First() const { return _first; }
  uint64_t End() const { return _first + Rows(); }
  bool Holds(uint64_t row) const { return _first <= row && row < End(); }

  uint64_t HandleOf(size_t at) const {
    return reinterpret_cast<uintptr_t>(this) | at;
  }
  std::span<uint64_t> FirstWords() { return {_first_words.data(), Rows()}; }
  ordering::WordRow Item(size_t at) const {
    return {.word = _first_words[at], .row = HandleOf(at)};
  }
  const KeyArrays::Source& Source(size_t part) const { return _sources[part]; }

  void Restart(size_t input, uint64_t first);
  void Append(const duckdb::DataChunk& keys);

 private:
  KeyColumns _keys;
  ScratchVector<uint64_t> _first_words;
  std::vector<KeyArrays::Source> _sources;
  size_t _input = 0;
  uint64_t _first = 0;
};

static_assert(alignof(KeyChunk) == KeyChunk::kRows);

class ChunkValues {
 public:
  struct Source {
    uint32_t part = 0;
    uint32_t word_bytes = 0;
  };

  template<typename Use>
  void With(const Source& source, Use&& use) const {
    VisitOrderedWord(source.word_bytes, [&]<typename Word> {
      use([part = source.part](uint64_t handle) {
        const void* const words = KeyChunk::Of(handle).Source(part).words;
        return uint64_t{static_cast<const Word*>(words)[KeyChunk::At(handle)]};
      });
    });
  }

  const duckdb::string_t* Text(const Source& source, uint64_t handle) const {
    return KeyArrays{}.Text(KeyChunk::Of(handle).Source(source.part),
                            KeyChunk::At(handle));
  }
};

class KeyLayout {
 public:
  using Plan = ordering::KeyPlan<ChunkValues>;
  using Keys = Plan::Keys;

  KeyLayout(std::vector<duckdb::LogicalType> types,
            std::vector<duckdb::OrderModifiers> modifiers,
            std::vector<KeyRange> ranges);

  KeyLayout(const KeyLayout&) = delete;
  KeyLayout& operator=(const KeyLayout&) = delete;

  const std::vector<duckdb::LogicalType>& Types() const { return _types; }
  Keys SortKeys() const { return _plan.SortKeys(); }

  std::unique_ptr<KeyChunk> MakeChunk(size_t capacity) const {
    return std::make_unique<KeyChunk>(_types, _modifiers, _ranges, capacity);
  }
  void Append(KeyChunk& chunk, const duckdb::DataChunk& keys) const;

 private:
  std::vector<duckdb::LogicalType> _types;
  std::vector<duckdb::OrderModifiers> _modifiers;
  std::vector<KeyRange> _ranges;
  Plan _plan;
};

}  // namespace irs
