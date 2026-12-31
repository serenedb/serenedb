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
#include <atomic>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/utils/bits/simd.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/meta/dispatch.hpp"
#include "iresearch/utils/system/cpu_features.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/cached_texts.hpp"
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

IRS_FORCE_INLINE constexpr uint64_t WordWithHash(hash_t hash) {
  constexpr uint64_t kInverse = 0xcfee444d8b59a89b;
  static_assert(kInverse * stable::kMultiplier == 1);
  hash ^= hash >> 32;
  hash *= kInverse;
  hash ^= hash >> 32;
  hash *= kInverse;
  return hash ^ (hash >> 32);
}
static_assert(WordWithHash(VectorOperations::kNullHash) == kNullWord);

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

template<stable::KeyIndex kKey>
IRS_TARGET_AVX512_VAES idx_t HashBlocksAvx512(const uint64_t* blocks,
                                              idx_t count, hash_t* out) {
  const auto key = KeyX4(kKey);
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
                                                  uint64_t valid, idx_t count,
                                                  hash_t* out) {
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
      irs::simd::MoveMask(sizes > uint64_t{string_t::INLINE_LENGTH}) &
      (valid >> i);
    longer |= rows << i;
    if (rows != 0xff) {
      HashBlocksX8(key, first, second, out + i);
    }
  }
  for (; i < count; ++i) {
    if ((valid >> i & 1) != 0 && !texts[i].IsInlined()) {
      longer |= uint64_t{1} << i;
    } else {
      out[i] = stable::HashInline(stable::LoadBlock(texts + i));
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

template<stable::KeyIndex kKey>
IRS_FORCE_INLINE hash_t HashBlock(stable::Block block) {
  static_assert(kKey == stable::kBlockKey || kKey == stable::kInlineKey);
  return kKey == stable::kBlockKey ? stable::HashBlock(block)
                                   : stable::HashInline(block);
}

template<stable::KeyIndex kKey>
void HashBlocks(const uint64_t* blocks, idx_t count, hash_t* out) {
  idx_t i = 0;
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    i = HashBlocksAvx512<kKey>(blocks, count, out);
  }
#endif
  for (; i < count; ++i) {
    out[i] = HashBlock<kKey>(stable::LoadBlock(blocks + 2 * i));
  }
}

IRS_FORCE_INLINE void HashInlined(const string_t& text, hash_t& out) {
  out = stable::HashInline(stable::LoadBlock(&text));
}

IRS_FORCE_INLINE void HashLong(const string_t& text, hash_t& out) {
  out = stable::HashLong(text.GetPointer(), text.GetSize());
}

//! Hashes the texts that hold their bytes themselves, returns the other rows
uint64_t HashInlined(const string_t* texts, uint64_t valid, idx_t count,
                     hash_t* out) {
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    return HashInlinedAvx512(texts, valid, count, out);
  }
#endif
  uint64_t longer = 0;
  for (idx_t i = 0; i < count; ++i) {
    longer |= uint64_t{!texts[i].IsInlined()} << i;
  }
  longer &= valid;
  ForEachOf(~longer & FirstRows(count), count,
            [&](idx_t i) IRS_FORCE_INLINE { HashInlined(texts[i], out[i]); });
  return longer;
}

struct Column;
struct Elements;

//! Loads `count` rows to `out`, or returns where they are already
using Load = const hash_t* (*)(Column& column, const sel_t* rows, idx_t begin,
                               idx_t count, hash_t* out);

class Room {
 public:
  template<typename T>
  T* Make(idx_t count) {
    static_assert(alignof(T) <= alignof(Line));
    static_assert(std::is_trivially_destructible_v<T>);
    const auto lines = (count * sizeof(T) + sizeof(Line) - 1) / sizeof(Line);
    if (lines <= _on_stack.size() - _used) {
      return reinterpret_cast<T*>(_on_stack.data() +
                                  std::exchange(_used, _used + lines));
    }
    auto& piece =
      _allocated.emplace_back(std::make_unique_for_overwrite<Line[]>(lines));
    return reinterpret_cast<T*>(piece.get());
  }
  void Hold(std::shared_ptr<CachedTexts> texts) {
    if (texts) {
      _held.push_back(std::move(texts));
    }
  }

 private:
  struct ABSL_CACHELINE_ALIGNED Line {
    std::byte bytes[ABSL_CACHELINE_SIZE];
  };

  static constexpr idx_t kBytesOnStack = 24 * 1024;

  std::array<Line, kBytesOnStack / sizeof(Line)> _on_stack;
  idx_t _used = 0;
  std::vector<std::unique_ptr<Line[]>> _allocated;
  absl::InlinedVector<std::shared_ptr<CachedTexts>, 2> _held;
};

struct ColumnSet {
  std::span<Column> columns;
  Words* scratch;
};

struct Column {
  bool IsFlat(const sel_t* rows) const { return !rows && !sel; }
  bool IsNumber() const { return words != hashes; }

  const_data_ptr_t data;
  const sel_t* sel;
  const validity_t* validity;
  Load words;
  Load hashes;
  ColumnSet children;
  Elements* elements;
  idx_t array_size;
  hash_t constant_word;
  hash_t constant_hash;
  hash_t* kept;
  //! The texts so far, all but a few
  bool are_long;
};

struct Elements {
  const hash_t* WordsOf(idx_t begin, idx_t count);
  const hash_t* WordsAt(const sel_t* rows, idx_t count);
  hash_t* RoomFor(idx_t count);

  static constexpr idx_t kShortList = 8;
  static constexpr idx_t kTogether = 2048;
  //! So many numbers between two lists are cheaper to load than to leave out
  static constexpr idx_t kLargestGap = 32;

  Room* room;
  idx_t count = 0;
  Column column{};
  bool are_words = false;
  idx_t sizes = 1;
  hash_t* words = nullptr;
  idx_t capacity = 0;
  std::array<list_entry_t, kChunk> entries;
  std::array<uint8_t, kChunk> is_valid;
};

constexpr idx_t kSampledRows = 256;

struct Rows {
  Rows First(idx_t most) const { return {selected, std::min(count, most)}; }

  const sel_t* selected = nullptr;
  idx_t count = 0;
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
  ForEachRow(
    column, rows, begin, count,
    [&, validity = column.validity](idx_t i, idx_t row)
      IRS_FORCE_INLINE { valid |= uint64_t{IsValid(validity, row)} << i; });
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
    out[i] = ValueOrNull(valid >> i & 1, out[i], VectorOperations::kNullHash);
  }
}

void PatchNulls(uint64_t valid, idx_t count, hash_t* out) {
  if (valid != FirstRows(count)) {
    irs::WithAvx512([&]()
                      IRS_FORCE_INLINE { PatchNullsLoop(valid, count, out); });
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

template<bool kHash, bool kRows, bool kSel, bool kNulls, typename T>
IRS_NO_INLINE void GatherNumbers(const T* IRS_RESTRICT values,
                                 const validity_t* IRS_RESTRICT validity,
                                 const sel_t* IRS_RESTRICT rows,
                                 const sel_t* IRS_RESTRICT sel, idx_t begin,
                                 idx_t count, hash_t null,
                                 hash_t* IRS_RESTRICT out) {
  for (idx_t i = 0; i < count; ++i) {
    const auto at = kRows ? idx_t{rows[begin + i]} : begin + i;
    const auto row = kSel ? idx_t{sel[at]} : at;
    const auto word = stable::WordOf(values[row]);
    const auto value = kHash ? stable::HashWord(word) : word;
    out[i] = kNulls ? ValueOrNull(IsValid(validity, row), value, null) : value;
  }
}

template<bool kHash, typename T>
void Gather(const Column& column, const sel_t* rows, idx_t begin, idx_t count,
            hash_t null, hash_t* out) {
  const auto* sel = column.sel;
  const auto* validity = column.validity;
  irs::Resolve(rows, [&]<bool kRows> IRS_FORCE_INLINE {
    irs::Resolve(sel, [&]<bool kSel> IRS_FORCE_INLINE {
      irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
        GatherNumbers<kHash, kRows, kSel, kNulls>(
          ValuesOf<T>(column), validity, rows, sel, begin, count, null, out);
      });
    });
  });
}

template<typename T>
const hash_t* NumberWords(Column& column, const sel_t* rows, idx_t begin,
                          idx_t count, hash_t* out) {
  if (!column.IsFlat(rows)) {
    Gather<false, T>(column, rows, begin, count, VectorOperations::kNullHash,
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
  irs::WithAvx512([&]()
                    IRS_FORCE_INLINE { HashNumbersLoop(values, count, out); });
}

template<typename T>
IRS_FORCE_INLINE void UnhashLoop(const hash_t* hashes, idx_t count, T* values) {
  for (idx_t i = 0; i < count; ++i) {
    values[i] = static_cast<T>(WordWithHash(hashes[i]));
  }
}

template<typename T>
const hash_t* NumberHashes(Column& column, const sel_t* rows, idx_t begin,
                           idx_t count, hash_t* out) {
  if (!column.IsFlat(rows)) {
    if (irs::HasAvx512()) {
      Gather<false, T>(column, rows, begin, count, kNullWord, out);
      HashNumbers(out, count, out);
    } else {
      Gather<true, T>(column, rows, begin, count, VectorOperations::kNullHash,
                      out);
    }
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
    HashBlocks<stable::kBlockKey>(
      reinterpret_cast<const uint64_t*>(values + begin), count, out);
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
  constexpr idx_t kFew = 8;
  if (count < kFew) {
    HashOneByOne(column, rows, begin, count, out);
    return out;
  }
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
    const auto longer = HashInlined(texts, valid, size, hashes);
    ForEachOf(longer, size,
              [&](idx_t i) IRS_FORCE_INLINE { HashLong(texts[i], hashes[i]); });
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

void StoreHashes(const Column& column, const sel_t* rows, idx_t begin,
                 idx_t count, const hash_t* hashes) {
  auto* const kept = column.kept;
  const auto* validity = column.validity;
  irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
    ForEachRow(column, rows, begin, count,
               [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
                 if (!kNulls || IsValid(validity, row)) {
                   std::atomic_ref{kept[row]}.store(hashes[i],
                                                    std::memory_order_relaxed);
                 }
               });
  });
}

const hash_t* KeptHashes(Column& column, const sel_t* rows, idx_t begin,
                         idx_t count, hash_t* out) {
  auto* const kept = column.kept;
  const auto load = [&](idx_t from, idx_t size) IRS_FORCE_INLINE {
    idx_t unknown = 0;
    ForEachRow(
      column, rows, from, size, [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
        out[i] = std::atomic_ref{kept[row]}.load(std::memory_order_relaxed);
        unknown += out[i] == 0;
      });
    return unknown;
  };
  const bool are_new = load(begin + count - 1, 1) != 0;
  const auto unknown = are_new ? count : load(begin, count);
  if (unknown > count / 2) {
    TextHashes(column, rows, begin, count, out);
    StoreHashes(column, rows, begin, count, out);
    return out;
  }
  for (idx_t i = 0; unknown != 0 && i < count; ++i) {
    if (out[i] == 0) {
      TextHashes(column, rows, begin + i, 1, out + i);
      StoreHashes(column, rows, begin + i, 1, out + i);
    }
  }
  return WithNulls(column, rows, begin, count, out);
}

void LoadInto(Load load, Column& column, const sel_t* rows, idx_t begin,
              idx_t count, hash_t* out) {
  const auto* loaded = load(column, rows, begin, count, out);
  if (loaded != out) {
    std::copy_n(loaded, count, out);
  }
}

void HashRows(const ColumnSet& set, const sel_t* rows, idx_t begin, idx_t count,
              hash_t* out) {
  const auto [columns, scratch] = set;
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
  if (column.children.columns.empty()) {
    std::fill_n(out, count, stable::HashBytes(nullptr, 0));
  } else {
    HashRows(column.children, rows, begin, count, out);
  }
  return WithNulls(column, rows, begin, count, out);
}

const hash_t* Elements::WordsOf(idx_t begin, idx_t count) {
  if (are_words) {
    return ValuesOf<hash_t>(column) + begin;
  }
  if (count == 0) {
    return nullptr;
  }
  return column.words(column, nullptr, begin, count, RoomFor(count));
}

const hash_t* Elements::WordsAt(const sel_t* rows, idx_t count) {
  return column.words(column, rows, 0, count, RoomFor(count));
}

hash_t* Elements::RoomFor(idx_t count) {
  if (count > capacity) {
    capacity = std::bit_ceil(count);
    words = room->Make<hash_t>(capacity);
  }
  return words;
}

IRS_FORCE_INLINE hash_t HashElements(const hash_t* words, idx_t count) {
  return stable::HashBytes(reinterpret_cast<const char*>(words),
                           count * sizeof(hash_t));
}

template<idx_t kSize>
constexpr auto kListKey = kSize == 1 ? stable::kInlineKey : stable::kBlockKey;

template<bool kHash, idx_t kSize>
IRS_FORCE_INLINE void PackList(const hash_t* words, idx_t size, idx_t i,
                               uint64_t* out) {
  static_assert(kSize == 1 || kSize == 2);
  auto block = stable::Block{};
  if constexpr (kSize == 1) {
    using irs::simd::U32x4;
    const auto word = std::bit_cast<U32x4>(U64x2{words[0], 0});
    const auto head = std::bit_cast<U32x4>(U64x2{size * sizeof(hash_t), 0});
    block = std::bit_cast<stable::Block>(
      __builtin_shufflevector(head, word, 0, 4, 5, 1));
  } else {
    block = stable::LoadBlock(words);
  }
  if constexpr (kHash) {
    out[i] = HashBlock<kListKey<kSize>>(block);
  } else {
    irs::simd::Store(out + 2 * i, std::bit_cast<U64x2>(block));
  }
}

//! Hashes lists of `size` elements each that lie one after another
void HashListsOfSize(const hash_t* words, idx_t size, idx_t count,
                     hash_t* out) {
  if (size == 2) {
    return HashBlocks<kListKey<2>>(words, count, out);
  }
  if (size == 1) {
    if (!irs::HasAvx512Vaes()) {
      for (idx_t i = 0; i < count; ++i) {
        PackList<true, 1>(words + i, 1, i, out);
      }
      return;
    }
    std::array<uint64_t, 2 * kChunk> blocks;
    for (idx_t at = 0; at < count; at += kChunk) {
      const auto together = std::min(kChunk, count - at);
      for (idx_t i = 0; i < together; ++i) {
        PackList<false, 1>(words + at + i, 1, i, blocks.data());
      }
      HashBlocks<kListKey<1>>(blocks.data(), together, out + at);
    }
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    out[i] = HashElements(words + i * size, size);
  }
}

template<idx_t kSize>
constexpr hash_t kBlockOfEmptyList[2] = {};
template<>
constexpr hash_t kBlockOfEmptyList<2>[2] = {
  stable::kKeys[2 * stable::kInlineKey] ^ stable::kKeys[2 * stable::kBlockKey],
  stable::kKeys[2 * stable::kInlineKey + 1] ^
    stable::kKeys[2 * stable::kBlockKey + 1],
};

template<bool kHash, idx_t kSize, bool kRows, bool kSel, bool kNulls>
IRS_NO_INLINE idx_t PackLists(const list_entry_t* IRS_RESTRICT entries,
                              const validity_t* IRS_RESTRICT validity,
                              const sel_t* IRS_RESTRICT rows,
                              const sel_t* IRS_RESTRICT sel, idx_t begin,
                              idx_t count, const hash_t* IRS_RESTRICT words,
                              idx_t first, uint8_t* IRS_RESTRICT is_valid,
                              uint64_t* IRS_RESTRICT out) {
  idx_t sizes = 0;
#pragma clang loop vectorize(disable) unroll_count(4)
  for (idx_t i = 0; i < count; ++i) {
    const auto at = kRows ? idx_t{rows[begin + i]} : begin + i;
    const auto row = kSel ? idx_t{sel[at]} : at;
    const auto [offset, length] = entries[row];
    const bool valid = !kNulls || IsValid(validity, row);
    const auto size = ValueOrNull(valid, length, 0);
    PackList<kHash, kSize>(
      size == kSize ? words + (offset - first) : kBlockOfEmptyList<kSize>, size,
      i, out);
    if constexpr (kNulls) {
      is_valid[i] = valid;
    }
    sizes |= size;
  }
  return sizes;
}

template<idx_t kSize>
bool HashListsOfSizeOrEmpty(const Column& lists, const sel_t* rows, idx_t begin,
                            idx_t count, const hash_t* words, idx_t first,
                            uint8_t* is_valid, hash_t* out) {
  const auto* sel = lists.sel;
  const bool packs_first = irs::HasAvx512Vaes();
  std::array<uint64_t, 2 * kChunk> blocks;
  idx_t sizes = 0;
  irs::Resolve(rows, [&]<bool kRows> IRS_FORCE_INLINE {
    irs::Resolve(sel, [&]<bool kSel> IRS_FORCE_INLINE {
      irs::Resolve(is_valid, [&]<bool kNulls> IRS_FORCE_INLINE {
        irs::Resolve(packs_first, [&]<bool kPack> IRS_FORCE_INLINE {
          sizes = PackLists<!kPack, kSize, kRows, kSel, kNulls>(
            ValuesOf<list_entry_t>(lists), lists.validity, rows, sel, begin,
            count, words, first, is_valid, kPack ? blocks.data() : out);
        });
      });
    });
  });
  if ((sizes | kSize) != kSize) {
    return false;
  }
  if (packs_first) {
    HashBlocks<kListKey<kSize>>(blocks.data(), count, out);
  }
  return true;
}

bool HashSmallLists(const Column& lists, const sel_t* rows, idx_t begin,
                    idx_t count, idx_t size, const hash_t* words, idx_t first,
                    uint8_t* is_valid, hash_t* out) {
  switch (size) {
    case 1:
      return HashListsOfSizeOrEmpty<1>(lists, rows, begin, count, words, first,
                                       is_valid, out);
    case 2:
      return HashListsOfSizeOrEmpty<2>(lists, rows, begin, count, words, first,
                                       is_valid, out);
    default:
      return false;
  }
}

template<bool kRows, bool kSel, bool kNulls>
IRS_NO_INLINE idx_t HashEachList(const list_entry_t* IRS_RESTRICT entries,
                                 const validity_t* IRS_RESTRICT validity,
                                 const sel_t* IRS_RESTRICT rows,
                                 const sel_t* IRS_RESTRICT sel, idx_t begin,
                                 idx_t count, const hash_t* IRS_RESTRICT words,
                                 uint8_t* IRS_RESTRICT is_valid,
                                 hash_t* IRS_RESTRICT out) {
  idx_t sizes = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto at = kRows ? idx_t{rows[begin + i]} : begin + i;
    const auto row = kSel ? idx_t{sel[at]} : at;
    const auto [offset, length] = entries[row];
    const bool valid = !kNulls || IsValid(validity, row);
    const auto size = ValueOrNull(valid, length, 0);
    out[i] = HashElements(size == 0 ? words : words + offset, size);
    if constexpr (kNulls) {
      is_valid[i] = valid;
    }
    sizes |= size;
  }
  return sizes;
}

void HashScatteredWords(const Column& lists, const sel_t* rows, idx_t begin,
                        idx_t count, uint8_t* is_valid, hash_t* out) {
  auto& elements = *lists.elements;
  const auto* words = ValuesOf<hash_t>(elements.column);
  if (HashSmallLists(lists, rows, begin, count, elements.sizes, words, 0,
                     is_valid, out)) {
    return;
  }
  const auto* sel = lists.sel;
  irs::Resolve(rows, [&]<bool kRows> IRS_FORCE_INLINE {
    irs::Resolve(sel, [&]<bool kSel> IRS_FORCE_INLINE {
      irs::Resolve(is_valid, [&]<bool kNulls> IRS_FORCE_INLINE {
        elements.sizes = HashEachList<kRows, kSel, kNulls>(
          ValuesOf<list_entry_t>(lists), lists.validity, rows, sel, begin,
          count, words, is_valid, out);
      });
    });
  });
}

template<bool kArray>
const list_entry_t* EntriesOf(const Column& column, const sel_t* rows,
                              idx_t begin, idx_t count, bool has_nulls) {
  if (!kArray && column.IsFlat(rows) && !has_nulls) {
    return ValuesOf<list_entry_t>(column) + begin;
  }
  const auto* validity = column.validity;
  auto& elements = *column.elements;
  irs::Resolve(has_nulls, [&]<bool kNulls> IRS_FORCE_INLINE {
    ForEachRow(
      column, rows, begin, count, [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
        const auto entry =
          kArray ? list_entry_t{row * column.array_size, column.array_size}
                 : ValuesOf<list_entry_t>(column)[row];
        const bool valid = !kNulls || IsValid(validity, row);
        const auto keep = uint64_t{0} - uint64_t{valid};
        elements.entries[i] = {entry.offset & keep, entry.length & keep};
        if constexpr (kNulls) {
          elements.is_valid[i] = valid;
        }
      });
  });
  return elements.entries.data();
}

void HashListsOf(const hash_t* words, idx_t first, const list_entry_t* entries,
                 idx_t count, idx_t sizes, hash_t* out) {
  Column lists{};
  lists.data = reinterpret_cast<const_data_ptr_t>(entries);
  if (HashSmallLists(lists, nullptr, 0, count, sizes, words, first, nullptr,
                     out)) {
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    const auto [offset, length] = entries[i];
    out[i] =
      HashElements(length == 0 ? words : words + (offset - first), length);
  }
}

void HashScatteredLists(Elements& elements, const list_entry_t* entries,
                        idx_t count, idx_t sizes, hash_t* out) {
  std::array<list_entry_t, kChunk> packed;
  std::array<sel_t, kChunk * Elements::kShortList> rows;
  idx_t used = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto [offset, length] = entries[i];
    packed[i] = {used, length};
    for (idx_t k = 0; k < length; ++k) {
      rows[used + k] = static_cast<sel_t>(offset + k);
    }
    used += length;
  }
  HashListsOf(elements.WordsAt(rows.data(), used), 0, packed.data(), count,
              sizes, out);
}

void HashLists(Elements& elements, const list_entry_t* entries, idx_t count,
               hash_t* out) {
  idx_t gaps = 0;
  idx_t other_sizes = 0;
  auto sizes = entries[0].length;
  for (idx_t i = 1; i < count; ++i) {
    gaps |= entries[i].offset ^ (entries[i - 1].offset + entries[i - 1].length);
    other_sizes |= entries[i].length ^ entries[i - 1].length;
    sizes |= entries[i].length;
  }
  const auto empty = HashElements(nullptr, 0);
  if (sizes == 0) {
    std::fill_n(out, count, empty);
    return;
  }
  elements.sizes = sizes;
  const auto hash = [&](idx_t from, idx_t to, idx_t first, idx_t last) {
    HashListsOf(elements.WordsOf(first, last - first), first, entries + from,
                to - from, sizes, out + from);
  };
  if (gaps == 0) {
    const auto begin = entries[0].offset;
    const auto end = entries[count - 1].offset + entries[count - 1].length;
    if (elements.are_words || end - begin <= Elements::kTogether) {
      return other_sizes == 0
               ? HashListsOfSize(elements.WordsOf(begin, end - begin),
                                 entries[0].length, count, out)
               : hash(0, count, begin, end);
    }
  }
  if (elements.are_words) {
    return hash(0, count, 0, 0);
  }
  auto first = std::numeric_limits<idx_t>::max();
  idx_t last = 0;
  idx_t used = 0;
  for (idx_t i = 0; i < count; ++i) {
    const auto [offset, length] = entries[i];
    first = length == 0 ? first : std::min(first, offset);
    last = length == 0 ? last : std::max(last, offset + length);
    used += length;
  }
  const auto range = last - first;
  if (range <= Elements::kTogether &&
      (elements.column.IsNumber() || range <= used)) {
    return hash(0, count, first, last);
  }
  if (used < count * Elements::kShortList) {
    return HashScatteredLists(elements, entries, count, sizes, out);
  }
  const auto largest_gap =
    elements.column.IsNumber() ? Elements::kLargestGap : 0;
  for (idx_t begin = 0, end; begin < count; begin = end) {
    end = begin + 1;
    if (entries[begin].length == 0) {
      out[begin] = empty;
      continue;
    }
    first = entries[begin].offset;
    last = first + entries[begin].length;
    for (; end < count; ++end) {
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

bool MayHaveNulls(const Column& column, const sel_t* rows, idx_t begin,
                  idx_t count) {
  if (!column.validity || !column.IsFlat(rows)) {
    return column.validity;
  }
  for (idx_t at = 0; at < count; at += kMaskRows) {
    const auto size = std::min(kMaskRows, count - at);
    if (ValidRows(column, rows, begin + at, size) != FirstRows(size)) {
      return true;
    }
  }
  return false;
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
      HashListsOfSize(elements.WordsOf((begin + at) * size, arrays * size),
                      size, arrays, out + at);
    }
    return WithNulls(column, rows, begin, count, out);
  }
  for (idx_t at = 0; at < count; at += kChunk) {
    const auto size = std::min(kChunk, count - at);
    const bool has_nulls = MayHaveNulls(column, rows, begin + at, size);
    const bool are_scattered = has_nulls || !column.IsFlat(rows);
    if (!kArray && elements.are_words && are_scattered) {
      HashScatteredWords(column, rows, begin + at, size,
                         has_nulls ? elements.is_valid.data() : nullptr,
                         out + at);
    } else {
      HashLists(elements,
                EntriesOf<kArray>(column, rows, begin + at, size, has_nulls),
                size, out + at);
    }
    if (has_nulls) {
      for (idx_t i = 0; i < size; ++i) {
        out[at + i] = ValueOrNull(elements.is_valid[i], out[at + i],
                                  VectorOperations::kNullHash);
      }
    }
  }
  return out;
}

bool LoadsAllElements(const Column& column, Rows rows) {
  constexpr idx_t kLeastRepeats = 2;
  constexpr idx_t kLongestLists = 32;
  const auto& elements = *column.elements;
  const auto count = elements.count;
  if (elements.are_words || rows.count == 0 ||
      count > rows.count * kLongestLists) {
    return false;
  }
  const bool are_in_order = column.IsFlat(rows.selected) && !column.validity;
  if (elements.column.IsNumber()) {
    return !are_in_order;
  }
  const auto* entries = ValuesOf<list_entry_t>(column);
  const auto sample = rows.First(kSampledRows);
  idx_t used = 0;
  for (idx_t begin = 0; begin < sample.count; begin += kMaskRows) {
    const auto size = std::min(kMaskRows, sample.count - begin);
    const auto valid = ValidRows(column, sample.selected, begin, size);
    ForEachRow(column, sample.selected, begin, size,
               [&](idx_t i, idx_t row) IRS_FORCE_INLINE {
                 used += ValueOrNull(valid >> i & 1, entries[row].length, 0);
               });
  }
  const auto used_by_all = used * rows.count / sample.count;
  return are_in_order ? used_by_all > kLeastRepeats * count
                      : used_by_all * 5 >= count * 2;
}

void LoadElements(Column& column, Rows rows) {
  if (LoadsAllElements(column, rows)) {
    auto& elements = *column.elements;
    elements.column.data =
      reinterpret_cast<const_data_ptr_t>(elements.WordsOf(0, elements.count));
    elements.are_words = true;
  }
}

void Prepare(Column& column, const Vector& vector, Rows rows, Room& room);

ColumnSet PrepareAll(std::span<const Vector> vectors, Rows rows, Room& room) {
  const auto count = vectors.size();
  auto* columns = room.Make<Column>(count);
  std::uninitialized_value_construct_n(columns, count);
  for (idx_t i = 0; i < count; ++i) {
    Prepare(columns[i], vectors[i], rows, room);
  }
  return {
    .columns = {columns, count},
    .scratch = count > 1
                 ? room.Make<Words>(std::min(count, stable::kGroupWords))
                 : nullptr,
  };
}

Elements& PrepareElements(const Vector& child, Room& room) {
  auto& elements = *room.Make<Elements>(1);
  std::construct_at(&elements, &room);
  auto& column = elements.column;
  Prepare(column, child, {}, room);
  elements.are_words = column.words == &NumberWords<hash_t> &&
                       column.IsFlat(nullptr) && !column.validity;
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

std::shared_ptr<CachedTexts> KeepHashes(Column& column, const Vector& values,
                                        idx_t rows) {
  auto texts = values.Buffer().GetCachedTexts();
  auto* kept = texts ? texts->HashesFor(rows) : nullptr;
  if (kept) {
    column.kept =
      kept + (ValuesOf<string_t>(column) -
              FlatVector::GetData<string_t>(texts->Dictionary()->data));
    SetHashes(column, &KeptHashes);
  }
  return texts;
}

//! Returns whether it is a type that isn't nested
bool SetFlatLoads(Column& column, PhysicalType type) {
  return irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    type,
    [&]<typename T> IRS_FORCE_INLINE {
      if constexpr (std::is_same_v<T, string_t>) {
        SetHashes(column, &TextHashes);
      } else if constexpr (sizeof(T) > sizeof(hash_t)) {
        SetHashes(column, &BlockHashes<T>);
      } else if constexpr (std::is_integral_v<T>) {
        SetWords<std::make_unsigned_t<T>>(column);
      } else {
        SetWords<T>(column);
      }
      return true;
    },
    [] { return false; });
}

void SetLoads(Column& column, const Vector& vector, Rows rows, Room& room) {
  const auto type = vector.GetType().InternalType();
  if (SetFlatLoads(column, type)) {
    return;
  }
  switch (type) {
    case PhysicalType::STRUCT:
      column.children =
        PrepareAll(StructVector::GetEntries(vector), rows, room);
      return SetHashes(column, &StructHashes);
    case PhysicalType::LIST:
      column.elements = &PrepareElements(ListVector::GetChild(vector), room);
      column.elements->count = ListVector::GetListSize(vector);
      return SetHashes(column, &ElementHashes<false>);
    case PhysicalType::ARRAY:
      column.array_size = ArrayType::GetSize(vector.GetType());
      column.elements = &PrepareElements(ArrayVector::GetChild(vector), room);
      return SetHashes(column, &ElementHashes<true>);
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Invalid Type [", vector.GetType().ToString(),
                              "]: Invalid type for hash"));
  }
}

bool MayBeCostlyToHash(PhysicalType type) {
  return !TypeIsConstantSize(type) || type == PhysicalType::INTERVAL;
}

bool AreCostlyToHash(const Column& column, PhysicalType type, Rows rows) {
  const idx_t short_list = irs::HasAvx512Vaes() ? 1 : 0;
  const auto is_valid = [&](idx_t row) {
    return !column.validity || IsValid(column.validity, row);
  };
  if (type == PhysicalType::VARCHAR) {
    idx_t longer = 0;
    ForEachRow(column, rows.selected, 0, rows.count,
               [&](idx_t, idx_t row) IRS_FORCE_INLINE {
                 longer += is_valid(row) &&
                           !ValuesOf<string_t>(column)[row].IsInlined();
               });
    return longer != 0;
  }
  if (type == PhysicalType::LIST && column.elements->column.IsNumber()) {
    idx_t elements = 0;
    ForEachRow(column, rows.selected, 0, rows.count,
               [&](idx_t, idx_t row) IRS_FORCE_INLINE {
                 elements += is_valid(row)
                               ? ValuesOf<list_entry_t>(column)[row].length
                               : 0;
               });
    return elements > short_list * rows.count;
  }
  return true;
}

std::span<const sel_t> UsedValues(const Column& column, Rows rows, Room& room) {
  if (!rows.selected) {
    return {column.sel, rows.count};
  }
  auto* values = room.Make<sel_t>(rows.count);
  for (idx_t i = 0; i < rows.count; ++i) {
    values[i] = column.sel[rows.selected[i]];
  }
  return {values, rows.count};
}

struct ValueRange {
  explicit ValueRange(std::span<const sel_t> values) {
    auto least = std::numeric_limits<sel_t>::max();
    sel_t most = 0;
    for (const auto value : values) {
      least = std::min(least, value);
      most = std::max(most, value);
    }
    first = least;
    last = most;
  }
  idx_t Size() const { return idx_t{last} - first + 1; }

  sel_t first;
  sel_t last;
};

IRS_FORCE_INLINE idx_t MarkUsed(std::span<const sel_t> values, ValueRange range,
                                uint8_t* is_used) {
  const std::span marks{is_used, range.Size()};
  absl::c_fill(marks, 0);
  for (const auto value : values) {
    marks[value - range.first] = 1;
  }
  return absl::c_count(marks, 1);
}

bool HashRepeatedValues(Column& column, PhysicalType type, Rows rows,
                        Room& room) {
  constexpr idx_t kFewestRows = 64;
  constexpr idx_t kMostValuesPerRow = 4;
  constexpr idx_t kLeastRepeats = 2;
  if (rows.count < kFewestRows || !MayBeCostlyToHash(type)) {
    return false;
  }
  const auto most_values = kMostValuesPerRow * rows.count;
  const auto sample = rows.First(kSampledRows);
  const auto sampled_values = UsedValues(column, sample, room);
  const ValueRange sampled_range{sampled_values};
  if (sampled_range.Size() > most_values ||
      !AreCostlyToHash(column, type, sample)) {
    return false;
  }
  auto* is_used = room.Make<uint8_t>(most_values);
  if (MarkUsed(sampled_values, sampled_range, is_used) >
      sample.count - sample.count / 8) {
    return false;
  }
  const auto used_values = UsedValues(column, rows, room);
  const ValueRange range{used_values};
  if (range.Size() > most_values) {
    return false;
  }
  const auto used = MarkUsed(used_values, range, is_used);
  if (used * kLeastRepeats > rows.count) {
    return false;
  }
  auto* values = room.Make<sel_t>(used + 1);
  for (idx_t i = 0, at = 0; i < range.Size(); ++i) {
    values[at] = static_cast<sel_t>(range.first + i);
    at += is_used[i];
  }
  auto dictionary = column;
  dictionary.sel = nullptr;
  if (type == PhysicalType::LIST) {
    LoadElements(dictionary, {.selected = values, .count = used});
  }
  const auto* hashed =
    dictionary.hashes(dictionary, values, 0, used, room.Make<hash_t>(used));
  auto* hashes = room.Make<hash_t>(idx_t{range.last} + 1);
  for (idx_t i = 0; i < used; ++i) {
    hashes[values[i]] = hashed[i];
  }
  column.data = reinterpret_cast<const_data_ptr_t>(hashes);
  column.validity = nullptr;
  SetHashes(column, &NumberWords<hash_t>);
  return true;
}

void Prepare(Column& column, const Vector& vector, Rows rows, Room& room) {
  StackDepth::Check();
  const auto vector_type = vector.GetVectorType();
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    rows = {};
  }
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
  SetLoads(column, vector, rows, room);
  room.Hold(KeepHashes(column, *values, rows.count));
  if (vector_type == VectorType::CONSTANT_VECTOR) {
    LoadInto(column.words, column, nullptr, 0, 1, &column.constant_word);
    LoadInto(column.hashes, column, nullptr, 0, 1, &column.constant_hash);
    column.words = &LoadConstant<&Column::constant_word>;
    column.hashes = &LoadConstant<&Column::constant_hash>;
    return;
  }
  const auto type = vector.GetType().InternalType();
  if (column.sel && !column.kept &&
      HashRepeatedValues(column, type, rows, room)) {
    return;
  }
  if (type == PhysicalType::LIST) {
    LoadElements(column, rows);
  }
}

bool HashFlat(const Vector& vector, Vector& hashes, idx_t count) {
  if (vector.GetVectorType() != VectorType::FLAT_VECTOR) {
    return false;
  }
  Column column{};
  column.data = FlatVector::GetData(vector);
  column.validity = vector.Buffer().GetValidityMask().GetData();
  if (!SetFlatLoads(column, vector.GetType().InternalType())) {
    return false;
  }
  const auto held = KeepHashes(column, vector, count);
  hashes.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(hashes, count_t(count));
  LoadInto(column.hashes, column, nullptr, 0, count,
           FlatVector::GetDataMutable<hash_t>(hashes));
  return true;
}

idx_t EndOfRows(const sel_t* rows, idx_t count) {
  sel_t last = 0;
  for (idx_t i = 0; i < count; ++i) {
    last = std::max(last, rows[i]);
  }
  return idx_t{last} + 1;
}

void HashColumns(std::span<const Vector> vectors, Vector& hashes,
                 const SelectionVector* rsel, idx_t count) {
  D_ASSERT(!vectors.empty());
  D_ASSERT(hashes.GetType().id() == LogicalType::HASH);
  if (count == 0) {
    FlatVector::SetSize(hashes, count_t(0));
    return;
  }
  if (vectors.size() == 1 && !rsel && HashFlat(vectors[0], hashes, count)) {
    return;
  }
  const auto* rows = rsel ? rsel->data() : nullptr;
  Room room;
  const auto set =
    PrepareAll(vectors, {.selected = rows, .count = count}, room);
  if (absl::c_all_of(vectors, [](const Vector& vector) {
        return vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
      })) {
    hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(hashes, count_t(count));
    HashRows(set, nullptr, 0, 1, ConstantVector::GetData<hash_t>(hashes));
    return;
  }
  hashes.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(hashes, count_t(count));
  auto* out = FlatVector::GetDataMutable<hash_t>(hashes);
  if (!rows) {
    HashRows(set, nullptr, 0, count, out);
    return;
  }
  if (absl::c_all_of(set.columns, [](const Column& column) {
        return column.IsNumber() && !column.sel;
      })) {
    const idx_t most_rows_per_selected = irs::HasAvx512() ? 4 : 2;
    const auto end = EndOfRows(rows, count);
    if (end <= count * most_rows_per_selected) {
      HashRows(set, nullptr, 0, end, out);
      return;
    }
  }
  Words selected;
  for (idx_t begin = 0; begin < count; begin += kChunk) {
    const auto size = std::min(kChunk, count - begin);
    HashRows(set, rows, begin, size, selected.words);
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

void VectorOperations::Hash(PhysicalType type, const_data_ptr_t values,
                            idx_t count, hash_t* hashes) {
  Column column{};
  column.data = values;
  if (!SetFlatLoads(column, type)) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                    ERR_MSG("Invalid type for hash"));
  }
  LoadInto(column.hashes, column, nullptr, 0, count, hashes);
}

bool VectorOperations::AddsItsHashToRow(const LogicalType& type) {
  const auto physical_type = type.InternalType();
  return !TypeIsConstantSize(physical_type) ||
         GetTypeIdSize(physical_type) > sizeof(hash_t);
}

bool VectorOperations::HashIdentifies(const PhysicalType type) {
  return IntegerTypes::With<bool, float, double>::Contains(type);
}

bool VectorOperations::HashGivesValue(const PhysicalType type) {
  const bool negative_zero_hashes_like_zero =
    type == PhysicalType::FLOAT || type == PhysicalType::DOUBLE;
  return HashIdentifies(type) && !negative_zero_hashes_like_zero;
}

void VectorOperations::Unhash(const hash_t* hashes, const idx_t count,
                              Vector& values) {
  irs::Resolve<IntegerTypes::BoolAsByte>(
    values.GetType().InternalType(), [&]<typename T> IRS_FORCE_INLINE {
      auto* const numbers = FlatVector::GetDataMutable<T>(values);
      irs::WithAvx512(
        [&]() IRS_FORCE_INLINE { UnhashLoop(hashes, count, numbers); });
    });
}

}  // namespace duckdb
