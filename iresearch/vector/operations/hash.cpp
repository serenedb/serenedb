////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

// This file contains the vectorized hash implementations

#include <absl/algorithm/container.h>
#include <absl/base/optimization.h>
#include <absl/container/inlined_vector.h>
#include <absl/hash/stable_hash.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

namespace stable = absl::stable_hash;
using irs::simd::U64x2;

constexpr idx_t kMaskRows = ValidityMask::BITS_PER_VALUE;
constexpr idx_t kChunk = 2 * kMaskRows;

struct ABSL_CACHELINE_ALIGNED Words {
  hash_t words[kChunk];
};

constexpr Words kZeros{};

//! The word whose hash is that of NULL
constexpr hash_t kNullWord = 0xd753516bcc57f282;
static_assert(stable::HashWord(kNullWord) == VectorOperations::kNullHash);

IRS_FORCE_INLINE hash_t ValueOrNull(bool valid, hash_t value, hash_t null) {
  const auto keep = uint64_t{0} - uint64_t{valid};
  return (value & keep) | (null & ~keep);
}

IRS_FORCE_INLINE constexpr uint64_t FirstRows(idx_t count) {
  return ~uint64_t{0} >> (kMaskRows - count);
}

template<typename F>
IRS_FORCE_INLINE void ForEachOf(uint64_t rows, idx_t count, F&& f) {
  if (rows == FirstRows(count)) {
    for (idx_t i = 0; i < count; ++i) {
      f(i);
    }
    return;
  }
  for (; rows != 0; rows &= rows - 1) {
    f(static_cast<idx_t>(std::countr_zero(rows)));
  }
}

#if defined(__x86_64__)

using irs::simd::U64x8;

struct RowPairs {
  U64x8 even;
  U64x8 odd;
};

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 SpreadX4(uint64_t low,
                                                       uint64_t high) {
  return U64x8{low, high, low, high, low, high, low, high};
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 KeyX4(stable::KeyIndex key) {
  return SpreadX4(stable::kKeys[2 * key], stable::kKeys[2 * key + 1]);
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 LoadX4(const void* from) {
  U64x8 lanes;
  std::memcpy(&lanes, from, sizeof(lanes));
  return lanes;
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE RowPairs
LoadPairsX4(const hash_t* low, const hash_t* high) {
  const auto left = LoadX4(low);
  const auto right = LoadX4(high);
  return {
    .even = __builtin_shufflevector(left, right, 0, 8, 2, 10, 4, 12, 6, 14),
    .odd = __builtin_shufflevector(left, right, 1, 9, 3, 11, 5, 13, 7, 15),
  };
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 NextX4(U64x8 lanes,
                                                     U64x8 blocks) {
  return irs::simd::AesEncRound(irs::simd::AesEncRound(lanes, U64x8{}), blocks);
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 ScrambleX4(U64x8 lanes,
                                                         U64x8 tweak) {
  using irs::simd::AesEncRound;
  return AesEncRound(
    AesEncRound(AesEncRound(AesEncRound(lanes, tweak), U64x8{}), U64x8{}),
    U64x8{});
}

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE void HashBlocksX8(U64x8 key,
                                                          U64x8 first,
                                                          U64x8 second,
                                                          hash_t* out) {
  irs::simd::Store(
    out, __builtin_shufflevector(ScrambleX4(key ^ first, U64x8{}),
                                 ScrambleX4(key ^ second, U64x8{}), 0, 2, 4, 6,
                                 8, 10, 12, 14));
}

IRS_TARGET_AVX512_VAES idx_t HashBlocksAvx512(const uint64_t* blocks,
                                              idx_t count, hash_t* out) {
  const auto key = KeyX4(stable::kBlockKey);
  idx_t i = 0;
  for (; i + 8 <= count; i += 8) {
    HashBlocksX8(key, LoadX4(blocks + 2 * i), LoadX4(blocks + 2 * i + 8),
                 out + i);
  }
  return i;
}

template<idx_t kPairs>
IRS_TARGET_AVX512_VAES idx_t HashPairsAvx512(const hash_t* const* words,
                                             idx_t columns, idx_t count,
                                             hash_t* out) {
  const auto key = KeyX4(stable::kGroupKey);
  const auto tweak = SpreadX4(columns, 0);
  idx_t i = 0;
  for (; i + 8 <= count; i += 8) {
    auto lanes = LoadPairsX4(words[0] + i, words[1] + i);
    lanes.even ^= key;
    lanes.odd ^= key;
    for (idx_t pair = 1; pair < kPairs; ++pair) {
      const auto blocks =
        LoadPairsX4(words[2 * pair] + i, words[2 * pair + 1] + i);
      lanes.even = NextX4(lanes.even, blocks.even);
      lanes.odd = NextX4(lanes.odd, blocks.odd);
    }
    const auto even = ScrambleX4(lanes.even, tweak);
    const auto odd = ScrambleX4(lanes.odd, tweak);
    irs::simd::Store(
      out + i, __builtin_shufflevector(even, odd, 0, 8, 2, 10, 4, 12, 6, 14));
  }
  return i;
}

IRS_TARGET_AVX512_VAES uint64_t HashInlinedAvx512(const string_t* texts,
                                                  idx_t count, hash_t* out) {
  const auto key = KeyX4(stable::kInlineKey);
  uint64_t longer = 0;
  idx_t i = 0;
  for (; i + 8 <= count; i += 8) {
    const auto first = LoadX4(texts + i);
    const auto second = LoadX4(texts + i + 4);
    const auto heads =
      __builtin_shufflevector(first, second, 0, 2, 4, 6, 8, 10, 12, 14);
    const auto sizes = heads & uint64_t{std::numeric_limits<uint32_t>::max()};
    const auto rows =
      irs::simd::MoveMask(sizes > uint64_t{string_t::INLINE_LENGTH});
    longer |= uint64_t{rows} << i;
    if (rows != 0xff) {
      HashBlocksX8(key, first, second, out + i);
    }
  }
  for (; i < count; ++i) {
    if (texts[i].IsInlined()) {
      out[i] = stable::HashInline(stable::LoadBlock(texts + i));
    } else {
      longer |= uint64_t{1} << i;
    }
  }
  return longer;
}

#endif

using TwoRows = std::array<stable::Block, 2>;

IRS_FORCE_INLINE TwoRows LoadTwoRows(const hash_t* low, const hash_t* high) {
  const auto left = irs::simd::Load<U64x2>(low);
  const auto right = irs::simd::Load<U64x2>(high);
  return {
    std::bit_cast<stable::Block>(__builtin_shufflevector(left, right, 0, 2)),
    std::bit_cast<stable::Block>(__builtin_shufflevector(left, right, 1, 3)),
  };
}

template<idx_t kPairs>
void HashPairs(const hash_t* const* words, idx_t columns, idx_t count,
               hash_t* out) {
  idx_t i = 0;
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    i = HashPairsAvx512<kPairs>(words, columns, count, out);
  }
#endif
  const auto key = stable::Key(stable::kGroupKey);
  const auto tweak = stable::Number(columns);
  for (; i + 2 <= count; i += 2) {
    auto rows = LoadTwoRows(words[0] + i, words[1] + i);
    rows[0] = stable::Start(key, rows[0]);
    rows[1] = stable::Start(key, rows[1]);
    for (idx_t pair = 1; pair < kPairs; ++pair) {
      const auto blocks =
        LoadTwoRows(words[2 * pair] + i, words[2 * pair + 1] + i);
      rows[0] = stable::Next(rows[0], blocks[0]);
      rows[1] = stable::Next(rows[1], blocks[1]);
    }
    const auto first = std::bit_cast<U64x2>(stable::Scramble(rows[0], tweak));
    const auto second = std::bit_cast<U64x2>(stable::Scramble(rows[1], tweak));
    irs::simd::Store(out + i, __builtin_shufflevector(first, second, 0, 2));
  }
  if (i < count) {
    out[i] = stable::HashWords(columns,
                               [&](size_t column) { return words[column][i]; });
  }
}

void HashGroups(const hash_t* const* words, idx_t columns, idx_t count,
                hash_t* out) {
  static_assert(stable::kGroupWords == 8);
  switch ((columns + 1) / 2) {
    case 1:
      return HashPairs<1>(words, columns, count, out);
    case 2:
      return HashPairs<2>(words, columns, count, out);
    case 3:
      return HashPairs<3>(words, columns, count, out);
    default:
      return HashPairs<4>(words, columns, count, out);
  }
}

void HashBlocks(const uint64_t* blocks, idx_t count, hash_t* out) {
  idx_t i = 0;
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    i = HashBlocksAvx512(blocks, count, out);
  }
#endif
  for (; i < count; ++i) {
    out[i] = stable::HashBlock(stable::LoadBlock(blocks + 2 * i));
  }
}

IRS_FORCE_INLINE void HashInlined(const string_t& text, hash_t& out) {
  out = stable::HashInline(stable::LoadBlock(&text));
}

IRS_FORCE_INLINE void HashLong(const string_t& text, hash_t& out) {
  out = stable::HashLong(text.GetPointer(), text.GetSize());
}

//! Hashes the texts that hold their bytes themselves, returns the other rows
uint64_t HashInlined(const string_t* texts, idx_t count, hash_t* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    return HashInlinedAvx512(texts, count, out);
  }
#endif
  uint64_t longer = 0;
  for (idx_t i = 0; i < count; ++i) {
    longer |= uint64_t{!texts[i].IsInlined()} << i;
  }
  ForEachOf(~longer & FirstRows(count), count, [&](idx_t i) IRS_FORCE_INLINE {
    HashInlined(texts[i], out[i]);
  });
  return longer;
}

struct Column;
struct Elements;

//! Loads `count` rows to `out`, or returns where they are already
using Load = const hash_t* (*)(Column& column, const sel_t* rows, idx_t begin,
                               idx_t count, hash_t* out);

struct Column {
  bool IsFlat(const sel_t* rows) const { return !rows && !sel; }

  const_data_ptr_t data;
  const sel_t* sel;
  const validity_t* validity;
  Load words;
  Load hashes;
  std::span<Column> children;
  Words* scratch;
  Elements* elements;
  idx_t array_size;
  hash_t constant_word;
  hash_t constant_hash;
  //! The texts so far, all but a few
  bool are_long;
};

struct Elements {
  const hash_t* WordsOf(idx_t begin, idx_t count);

  static constexpr idx_t kTogether = 2048;
  //! So many numbers between two lists are cheaper to load than to leave out
  static constexpr idx_t kLargestGap = 32;

  Column column{};
  bool are_words = false;
  bool are_numbers = false;
  std::array<list_entry_t, kChunk> entries;
  std::unique_ptr<hash_t[]> words;
  idx_t capacity = 0;
};

struct NestedColumns {
  std::vector<std::vector<Column>> children;
  std::vector<std::unique_ptr<Words[]>> scratch;
  std::vector<std::unique_ptr<Elements>> elements;
};

template<typename T>
IRS_FORCE_INLINE const T* ValuesOf(const Column& column) {
  return reinterpret_cast<const T*>(column.data);
}

template<typename F>
IRS_FORCE_INLINE void ForEachRow(const Column& column, const sel_t* rows,
                                 idx_t begin, idx_t count, F&& f) {
  const auto* sel = column.sel;
  irs::Resolve(rows, [&]<bool kRows> IRS_FORCE_INLINE {
    irs::Resolve(sel, [&]<bool kSel> IRS_FORCE_INLINE {
      for (idx_t i = 0; i < count; ++i) {
        const idx_t row = kRows ? rows[begin + i] : begin + i;
        f(i, kSel ? idx_t{sel[row]} : row);
      }
    });
  });
}

IRS_FORCE_INLINE bool IsValid(const validity_t* validity, idx_t row) {
  return validity[row / kMaskRows] >> (row % kMaskRows) & 1;
}

IRS_NO_INLINE uint64_t GatherValidity(const Column& column, const sel_t* rows,
                                      idx_t begin, idx_t count) {
  uint64_t valid = 0;
  ForEachRow(column, rows, begin, count,
             [&, validity = column.validity](idx_t i, idx_t row)
               IRS_FORCE_INLINE {
                 valid |= uint64_t{IsValid(validity, row)} << i;
               });
  return valid;
}

IRS_FORCE_INLINE uint64_t ValidRows(const Column& column, const sel_t* rows,
                                    idx_t begin, idx_t count) {
  const auto* validity = column.validity;
  if (!validity) {
    return FirstRows(count);
  }
  if (!column.IsFlat(rows)) {
    return GatherValidity(column, rows, begin, count);
  }
  const auto shift = begin % kMaskRows;
  auto valid = validity[begin / kMaskRows] >> shift;
  if (shift + count > kMaskRows) {
    valid |= validity[begin / kMaskRows + 1] << (kMaskRows - shift);
  }
  return valid & FirstRows(count);
}

IRS_FORCE_INLINE void PatchNullsLoop(uint64_t valid, idx_t count, hash_t* out) {
  for (idx_t i = 0; i < count; ++i) {
    out[i] =
      ValueOrNull(valid >> i & 1, out[i], VectorOperations::kNullHash);
  }
}

void PatchNulls(uint64_t valid, idx_t count, hash_t* out) {
  if (valid != FirstRows(count)) {
    irs::WithAvx512(
      [&]() IRS_FORCE_INLINE { PatchNullsLoop(valid, count, out); });
  }
}

IRS_NO_INLINE void PatchNulls(const Column& column, const sel_t* rows,
                              idx_t begin, idx_t count, hash_t* out) {
  for (idx_t at = 0; at < count; at += kMaskRows) {
    const auto size = std::min(kMaskRows, count - at);
    PatchNulls(ValidRows(column, rows, begin + at, size), size, out + at);
  }
}

IRS_FORCE_INLINE const hash_t* WithNulls(const Column& column,
                                         const sel_t* rows, idx_t begin,
                                         idx_t count, hash_t* out) {
  if (column.validity) {
    PatchNulls(column, rows, begin, count, out);
  }
  return out;
}

template<hash_t Column::* kValue>
const hash_t* LoadConstant(Column& column, const sel_t*, idx_t, idx_t count,
                           hash_t* out) {
  std::fill_n(out, count, column.*kValue);
  return out;
}

template<typename T>
void GatherWords(const Column& column, const sel_t* rows, idx_t begin,
                 idx_t count, hash_t null, hash_t* out) {
  const auto* values = ValuesOf<T>(column);
  const auto* validity = column.validity;
  irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
    ForEachRow(column, rows, begin, count,
               [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
                 const auto word = stable::WordOf(values[row]);
                 out[i] = kNulls
                            ? ValueOrNull(IsValid(validity, row), word, null)
                            : word;
               });
  });
}

template<typename T>
const hash_t* NumberWords(Column& column, const sel_t* rows, idx_t begin,
                          idx_t count, hash_t* out) {
  if (!column.IsFlat(rows)) {
    GatherWords<T>(column, rows, begin, count, VectorOperations::kNullHash,
                   out);
    return out;
  }
  const auto* values = ValuesOf<T>(column) + begin;
  if constexpr (std::is_same_v<T, hash_t>) {
    if (!column.validity) {
      return values;
    }
  }
  for (idx_t i = 0; i < count; ++i) {
    out[i] = stable::WordOf(values[i]);
  }
  return WithNulls(column, rows, begin, count, out);
}

template<typename T>
IRS_FORCE_INLINE void HashNumbersLoop(const T* values, idx_t count,
                                      hash_t* out) {
  for (idx_t i = 0; i < count; ++i) {
    out[i] = stable::HashWord(stable::WordOf(values[i]));
  }
}

template<typename T>
void HashNumbers(const T* values, idx_t count, hash_t* out) {
  irs::WithAvx512(
    [&]() IRS_FORCE_INLINE { HashNumbersLoop(values, count, out); });
}

template<typename T>
const hash_t* NumberHashes(Column& column, const sel_t* rows, idx_t begin,
                           idx_t count, hash_t* out) {
  if (!column.IsFlat(rows)) {
    GatherWords<T>(column, rows, begin, count, kNullWord, out);
    HashNumbers(out, count, out);
    return out;
  }
  const auto* values = ValuesOf<T>(column) + begin;
  if constexpr (std::is_floating_point_v<T>) {
    for (idx_t i = 0; i < count; ++i) {
      out[i] = stable::WordOf(values[i]);
    }
    HashNumbers(out, count, out);
  } else {
    HashNumbers(values, count, out);
  }
  return WithNulls(column, rows, begin, count, out);
}

template<typename T>
const hash_t* BlockHashes(Column& column, const sel_t* rows, idx_t begin,
                          idx_t count, hash_t* out) {
  const auto* values = ValuesOf<T>(column);
  if (!std::is_same_v<T, interval_t> && column.IsFlat(rows)) {
    HashBlocks(reinterpret_cast<const uint64_t*>(values + begin), count, out);
    return WithNulls(column, rows, begin, count, out);
  }
  const auto* validity = column.validity;
  irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
    ForEachRow(column, rows, begin, count,
               [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
                 const auto hash = absl::StableHash(values[row]);
                 out[i] = kNulls ? ValueOrNull(IsValid(validity, row), hash,
                                               VectorOperations::kNullHash)
                                 : hash;
               });
  });
  return out;
}

//! Hashes one text after another, returns how many were short
idx_t HashOneByOne(const Column& column, const sel_t* rows, idx_t begin,
                   idx_t count, hash_t* out) {
  const auto* values = ValuesOf<string_t>(column);
  const auto* validity = column.validity;
  idx_t inlined = 0;
  irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
    ForEachRow(column, rows, begin, count,
               [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
                 if (kNulls && !IsValid(validity, row)) {
                   out[i] = VectorOperations::kNullHash;
                 } else if (values[row].IsInlined()) {
                   HashInlined(values[row], out[i]);
                   ++inlined;
                 } else {
                   HashLong(values[row], out[i]);
                 }
               });
  });
  return inlined;
}

const hash_t* TextHashes(Column& column, const sel_t* rows, idx_t begin,
                         idx_t count, hash_t* out) {
  const auto* values = ValuesOf<string_t>(column);
  std::array<string_t, kMaskRows> gathered;
  idx_t at = 0;
  for (; at < count && !column.are_long; at += kMaskRows) {
    const auto size = std::min(kMaskRows, count - at);
    const auto* texts = values + begin + at;
    if (!column.IsFlat(rows)) {
      ForEachRow(column, rows, begin + at, size,
                 [&](idx_t i, idx_t row) { gathered[i] = values[row]; });
      texts = gathered.data();
    }
    auto* hashes = out + at;
    const auto valid = ValidRows(column, rows, begin + at, size);
    const auto longer = HashInlined(texts, size, hashes) & valid;
    ForEachOf(longer, size, [&](idx_t i) IRS_FORCE_INLINE {
      HashLong(texts[i], hashes[i]);
    });
    PatchNulls(valid, size, hashes);
    column.are_long =
      static_cast<idx_t>(std::popcount(valid ^ longer)) < size / 32;
  }
  if (at < count) {
    const auto rest = count - at;
    const auto inlined = HashOneByOne(column, rows, begin + at, rest, out + at);
    column.are_long = inlined < rest / 32;
  }
  return out;
}

void LoadInto(Load load, Column& column, const sel_t* rows, idx_t begin,
              idx_t count, hash_t* out) {
  const auto* loaded = load(column, rows, begin, count, out);
  if (loaded != out) {
    std::copy_n(loaded, count, out);
  }
}

void HashRows(std::span<Column> columns, Words* scratch, const sel_t* rows,
              idx_t begin, idx_t count, hash_t* out) {
  if (columns.size() == 1) {
    LoadInto(columns[0].hashes, columns[0], rows, begin, count, out);
    return;
  }
  for (idx_t at = 0; at < count; at += kChunk) {
    const auto size = std::min(kChunk, count - at);
    const hash_t* words[stable::kGroupWords + 1];
    idx_t used = 0;
    for (auto& column : columns) {
      if (used == stable::kGroupWords) {
        HashGroups(words, used, size, out + at);
        words[0] = out + at;
        used = 1;
      }
      words[used] =
        column.words(column, rows, begin + at, size, scratch[used].words);
      ++used;
    }
    words[used] = kZeros.words;
    HashGroups(words, used, size, out + at);
  }
}

const hash_t* StructHashes(Column& column, const sel_t* rows, idx_t begin,
                           idx_t count, hash_t* out) {
  StackDepth::Check();
  if (column.children.empty()) {
    std::fill_n(out, count, stable::HashBytes(nullptr, 0));
  } else {
    HashRows(column.children, column.scratch, rows, begin, count, out);
  }
  return WithNulls(column, rows, begin, count, out);
}

const hash_t* Elements::WordsOf(idx_t begin, idx_t count) {
  if (count == 0) {
    return nullptr;
  }
  if (are_words) {
    return ValuesOf<hash_t>(column) + begin;
  }
  if (count > capacity) {
    capacity = std::max(std::bit_ceil(count), kTogether);
    words = std::make_unique_for_overwrite<hash_t[]>(capacity);
  }
  return column.words(column, nullptr, begin, count, words.get());
}

IRS_FORCE_INLINE hash_t HashElements(const hash_t* words, idx_t count) {
  return stable::HashBytes(reinterpret_cast<const char*>(words),
                           count * sizeof(hash_t));
}

template<bool kArray>
const list_entry_t* EntriesOf(const Column& column, const sel_t* rows,
                              idx_t begin, idx_t count) {
  if (!kArray && column.IsFlat(rows) && !column.validity) {
    return ValuesOf<list_entry_t>(column) + begin;
  }
  auto& entries = column.elements->entries;
  ForEachRow(column, rows, begin, count, [&](idx_t i, idx_t row) {
    if (column.validity && !IsValid(column.validity, row)) {
      entries[i] = {0, 0};
    } else if constexpr (kArray) {
      entries[i] = {row * column.array_size, column.array_size};
    } else {
      entries[i] = ValuesOf<list_entry_t>(column)[row];
    }
  });
  return entries.data();
}

void HashLists(Elements& elements, const list_entry_t* entries, idx_t count,
               hash_t* out) {
  const auto hash = [&](idx_t from, idx_t to, idx_t first, idx_t last) {
    const auto* words = elements.WordsOf(first, last - first);
    for (auto i = from; i < to; ++i) {
      const auto [offset, length] = entries[i];
      out[i] = HashElements(length == 0 ? words : words + (offset - first),
                            length);
    }
  };
  auto first = std::numeric_limits<idx_t>::max();
  idx_t last = 0;
  idx_t used = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto [offset, length] = entries[i];
    first = length == 0 ? first : std::min(first, offset);
    last = length == 0 ? last : std::max(last, offset + length);
    used += length;
  }
  if (used == 0) {
    return hash(0, count, 0, 0);
  }
  const auto range = last - first;
  if (elements.are_words ||
      (range <= Elements::kTogether &&
       (elements.are_numbers || range <= used))) {
    return hash(0, count, first, last);
  }
  const auto largest_gap = elements.are_numbers ? Elements::kLargestGap : 0;
  for (idx_t begin = 0, end; begin < count; begin = end) {
    first = entries[begin].offset;
    last = first + entries[begin].length;
    for (end = begin + 1; end < count; ++end) {
      const auto [offset, length] = entries[end];
      if (length == 0) {
        continue;
      }
      if (offset - last > largest_gap ||
          offset + length - first > Elements::kTogether) {
        break;
      }
      last = offset + length;
    }
    hash(begin, end, first, last);
  }
}

template<bool kArray>
const hash_t* ElementHashes(Column& column, const sel_t* rows, idx_t begin,
                            idx_t count, hash_t* out) {
  StackDepth::Check();
  auto& elements = *column.elements;
  if (kArray && column.IsFlat(rows)) {
    const auto size = column.array_size;
    const auto together = std::max<idx_t>(Elements::kTogether / size, 1);
    for (idx_t at = 0; at < count; at += together) {
      const auto arrays = std::min(together, count - at);
      const auto* words = elements.WordsOf((begin + at) * size, arrays * size);
      for (idx_t i = 0; i < arrays; ++i) {
        out[at + i] = HashElements(words + i * size, size);
      }
    }
  } else {
    for (idx_t at = 0; at < count; at += kChunk) {
      const auto size = std::min(kChunk, count - at);
      HashLists(elements, EntriesOf<kArray>(column, rows, begin + at, size),
                size, out + at);
    }
  }
  return WithNulls(column, rows, begin, count, out);
}

void Prepare(Column& column, const Vector& vector, NestedColumns& nested);

Elements& PrepareElements(const Vector& child, NestedColumns& nested) {
  auto& elements = *nested.elements.emplace_back(std::make_unique<Elements>());
  auto& column = elements.column;
  Prepare(column, child, nested);
  elements.are_words = column.words == &NumberWords<hash_t> &&
                       column.IsFlat(nullptr) && !column.validity;
  elements.are_numbers = column.words != column.hashes;
  return elements;
}

template<typename T>
void SetWords(Column& column) {
  column.words = &NumberWords<T>;
  column.hashes = &NumberHashes<T>;
}

void SetHashes(Column& column, Load load) {
  column.words = load;
  column.hashes = load;
}

void SetLoads(Column& column, const Vector& vector, NestedColumns& nested) {
  switch (vector.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
    case PhysicalType::UINT8:
      return SetWords<uint8_t>(column);
    case PhysicalType::INT16:
    case PhysicalType::UINT16:
      return SetWords<uint16_t>(column);
    case PhysicalType::INT32:
    case PhysicalType::UINT32:
      return SetWords<uint32_t>(column);
    case PhysicalType::INT64:
    case PhysicalType::UINT64:
      return SetWords<uint64_t>(column);
    case PhysicalType::FLOAT:
      return SetWords<float>(column);
    case PhysicalType::DOUBLE:
      return SetWords<double>(column);
    case PhysicalType::INT128:
      return SetHashes(column, &BlockHashes<hugeint_t>);
    case PhysicalType::UINT128:
      return SetHashes(column, &BlockHashes<uhugeint_t>);
    case PhysicalType::INTERVAL:
      return SetHashes(column, &BlockHashes<interval_t>);
    case PhysicalType::VARCHAR:
      return SetHashes(column, &TextHashes);
    case PhysicalType::STRUCT: {
      const auto& entries = StructVector::GetEntries(vector);
      auto& children = nested.children.emplace_back(entries.size());
      column.children = children;
      if (entries.size() > 1) {
        const auto together = std::min(entries.size(), stable::kGroupWords);
        auto& scratch = nested.scratch.emplace_back(
          std::make_unique_for_overwrite<Words[]>(together));
        column.scratch = scratch.get();
      }
      for (idx_t i = 0; i < entries.size(); ++i) {
        Prepare(column.children[i], entries[i], nested);
      }
      return SetHashes(column, &StructHashes);
    }
    case PhysicalType::LIST:
      column.elements = &PrepareElements(ListVector::GetChild(vector), nested);
      return SetHashes(column, &ElementHashes<false>);
    case PhysicalType::ARRAY:
      column.array_size = ArrayType::GetSize(vector.GetType());
      column.elements = &PrepareElements(ArrayVector::GetChild(vector), nested);
      return SetHashes(column, &ElementHashes<true>);
    default:
      throw InvalidTypeException(vector.GetType(), "Invalid type for hash");
  }
}

void Prepare(Column& column, const Vector& vector, NestedColumns& nested) {
  StackDepth::Check();
  const auto vector_type = vector.GetVectorType();
  const auto* values = &vector;
  if (vector_type == VectorType::DICTIONARY_VECTOR) {
    column.sel = DictionaryVector::SelVector(vector).data();
    if (DictionaryVector::CanCacheHashes(vector)) {
      column.data =
        FlatVector::GetData(DictionaryVector::GetCachedHashes(vector));
      return SetHashes(column, &NumberWords<hash_t>);
    }
    values = &DictionaryVector::Child(vector);
  }
  if (vector_type != VectorType::CONSTANT_VECTOR &&
      values->GetVectorType() != VectorType::FLAT_VECTOR) {
    values->Flatten();
  }
  column.data = FlatVector::GetData(*values);
  column.validity = values->Buffer().GetValidityMask().GetData();
  SetLoads(column, vector, nested);
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    LoadInto(column.words, column, nullptr, 0, 1, &column.constant_word);
    LoadInto(column.hashes, column, nullptr, 0, 1, &column.constant_hash);
    column.words = &LoadConstant<&Column::constant_word>;
    column.hashes = &LoadConstant<&Column::constant_hash>;
  }
}

void HashColumns(std::span<const Vector> vectors, Vector& hashes,
                 const SelectionVector* rsel, idx_t count) {
  D_ASSERT(!vectors.empty());
  D_ASSERT(hashes.GetType().id() == LogicalType::HASH);
  if (count == 0) {
    FlatVector::SetSize(hashes, count_t(0));
    return;
  }
  NestedColumns nested;
  absl::InlinedVector<Column, stable::kGroupWords> columns(vectors.size());
  for (idx_t i = 0; i < vectors.size(); ++i) {
    Prepare(columns[i], vectors[i], nested);
  }
  const auto columns_span = absl::MakeSpan(columns);
  Words scratch[stable::kGroupWords];
  if (absl::c_all_of(vectors, [](const Vector& vector) {
        return vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
      })) {
    hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(hashes, count_t(count));
    HashRows(columns_span, scratch, nullptr, 0, 1,
             ConstantVector::GetData<hash_t>(hashes));
    return;
  }
  hashes.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(hashes, count_t(count));
  auto* out = FlatVector::GetDataMutable<hash_t>(hashes);
  if (!rsel) {
    HashRows(columns_span, scratch, nullptr, 0, count, out);
    return;
  }
  const auto* rows = rsel->data();
  Words selected;
  for (idx_t begin = 0; begin < count; begin += kChunk) {
    const auto size = std::min(kChunk, count - begin);
    HashRows(columns_span, scratch, rows, begin, size, selected.words);
    for (idx_t i = 0; i < size; ++i) {
      out[rows[begin + i]] = selected.words[i];
    }
  }
}

}  // namespace

void VectorOperations::Hash(std::span<const Vector> columns, Vector& hashes,
                            idx_t count) {
  HashColumns(columns, hashes, nullptr, count);
}

void VectorOperations::Hash(std::span<const Vector> columns, Vector& hashes,
                            const SelectionVector& rsel, idx_t count) {
  HashColumns(columns, hashes, &rsel, count);
}

void VectorOperations::Hash(const Vector& input, Vector& hashes, idx_t count) {
  HashColumns({&input, 1}, hashes, nullptr, count);
}

void VectorOperations::Hash(const Vector& input, Vector& hashes,
                            const SelectionVector& rsel, idx_t count) {
  HashColumns({&input, 1}, hashes, &rsel, count);
}

void VectorOperations::Hash(const Vector& input, Vector& hashes) {
  HashColumns({&input, 1}, hashes, nullptr, input.size());
}

}  // namespace duckdb
