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
#include <cstring>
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

constexpr idx_t kChunk = 128;

ABSL_CACHELINE_ALIGNED constexpr hash_t kZeros[kChunk] = {};

struct Kernels {
  void (*hash_words)(const hash_t* IRS_RESTRICT words, idx_t count,
                     hash_t* IRS_RESTRICT out);
  void (*hash_blocks)(const uint64_t* IRS_RESTRICT blocks, idx_t count,
                      hash_t* IRS_RESTRICT out);
  void (*hash_groups)(const hash_t* const* words, idx_t columns, idx_t count,
                      hash_t* out);
};

IRS_FORCE_INLINE void HashWordsLoop(const hash_t* IRS_RESTRICT words,
                                    idx_t count, hash_t* IRS_RESTRICT out) {
  for (idx_t i = 0; i < count; ++i) {
    out[i] = stable::HashWord(words[i]);
  }
}

void HashWords(const hash_t* IRS_RESTRICT words, idx_t count,
               hash_t* IRS_RESTRICT out) {
  HashWordsLoop(words, count, out);
}

void HashBlocks(const uint64_t* IRS_RESTRICT blocks, idx_t count,
                hash_t* IRS_RESTRICT out) {
  for (idx_t i = 0; i < count; ++i) {
    out[i] = stable::HashBlock(stable::LoadBlock(blocks + 2 * i));
  }
}

void HashGroupRows(const hash_t* const* words, idx_t columns, idx_t begin,
                   idx_t end, hash_t* out) {
  for (idx_t i = begin; i < end; ++i) {
    out[i] = stable::HashWords(columns,
                               [&](size_t column) { return words[column][i]; });
  }
}

void HashGroups(const hash_t* const* words, idx_t columns, idx_t count,
                hash_t* out) {
  HashGroupRows(words, columns, 0, count, out);
}

#if defined(__x86_64__)

using irs::simd::U64x8;

IRS_TARGET_AVX512 void HashWordsAvx512(const hash_t* IRS_RESTRICT words,
                                       idx_t count, hash_t* IRS_RESTRICT out) {
  HashWordsLoop(words, count, out);
}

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

IRS_TARGET_AVX512_VAES IRS_FORCE_INLINE U64x8 LoadX4(const uint64_t* from) {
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

IRS_TARGET_AVX512_VAES void HashBlocksAvx512(
  const uint64_t* IRS_RESTRICT blocks, idx_t count, hash_t* IRS_RESTRICT out) {
  const auto key = KeyX4(stable::kBlockKey);
  idx_t i = 0;
  for (; i + 8 <= count; i += 8) {
    const auto first = ScrambleX4(key ^ LoadX4(blocks + 2 * i), U64x8{});
    const auto second = ScrambleX4(key ^ LoadX4(blocks + 2 * i + 8), U64x8{});
    irs::simd::Store(out + i, __builtin_shufflevector(first, second, 0, 2, 4, 6,
                                                      8, 10, 12, 14));
  }
  HashBlocks(blocks + 2 * i, count - i, out + i);
}

IRS_TARGET_AVX512_VAES void HashGroupsAvx512(const hash_t* const* words,
                                             idx_t columns, idx_t count,
                                             hash_t* out) {
  const auto key = KeyX4(stable::kGroupKey);
  const auto tweak = SpreadX4(columns, 0);
  idx_t i = 0;
  for (; i + 8 <= count; i += 8) {
    auto lanes = LoadPairsX4(words[0] + i, words[1] + i);
    lanes.even ^= key;
    lanes.odd ^= key;
    for (idx_t column = 2; column < columns; column += 2) {
      const auto blocks = LoadPairsX4(words[column] + i, words[column + 1] + i);
      lanes.even = NextX4(lanes.even, blocks.even);
      lanes.odd = NextX4(lanes.odd, blocks.odd);
    }
    const auto even = ScrambleX4(lanes.even, tweak);
    const auto odd = ScrambleX4(lanes.odd, tweak);
    irs::simd::Store(
      out + i, __builtin_shufflevector(even, odd, 0, 8, 2, 10, 4, 12, 6, 14));
  }
  HashGroupRows(words, columns, i, count, out);
}

#endif

const Kernels kKernels = [] -> Kernels {
#if defined(__x86_64__)
  if (irs::HasAvx512Vaes()) {
    return {&HashWordsAvx512, &HashBlocksAvx512, &HashGroupsAvx512};
  }
  if (irs::HasAvx512()) {
    return {&HashWordsAvx512, &HashBlocks, &HashGroups};
  }
#endif
  return {&HashWords, &HashBlocks, &HashGroups};
}();

struct Column;

using Load = const hash_t* (*)(const Column& column, const sel_t* rows,
                               idx_t begin, idx_t count, hash_t* out);

struct Column {
  const_data_ptr_t data;
  const sel_t* sel;
  const validity_t* validity;
  Load words;
  Load hashes;
  std::span<const Column> children;
  const hash_t* elements;
  idx_t array_size;
  hash_t constant_word;
  hash_t constant_hash;
};

struct NestedColumns {
  std::vector<std::vector<Column>> children;
  std::vector<std::unique_ptr<hash_t[]>> elements;
};

template<typename T>
IRS_FORCE_INLINE const T* ValuesOf(const Column& column) {
  return reinterpret_cast<const T*>(column.data);
}

IRS_FORCE_INLINE idx_t RowAt(const sel_t* sel, idx_t row) {
  return sel ? sel[row] : row;
}

IRS_FORCE_INLINE bool IsValid(const validity_t* validity, idx_t row) {
  idx_t entry;
  idx_t bit;
  ValidityMask::GetEntryIndex(row, entry, bit);
  return ValidityMask::RowIsValid(validity[entry], bit);
}

void PatchNulls(const Column& column, const sel_t* rows, idx_t begin,
                idx_t count, hash_t* out) {
  if (!column.validity) {
    return;
  }
  for (idx_t i = 0; i < count; ++i) {
    if (!IsValid(column.validity, RowAt(column.sel, RowAt(rows, begin + i)))) {
      out[i] = VectorOperations::kNullHash;
    }
  }
}

template<typename T, typename F>
IRS_FORCE_INLINE void ForEachRow(const Column& column, const sel_t* rows,
                                 idx_t begin, idx_t count, F&& f) {
  const auto* data = ValuesOf<T>(column);
  const auto* sel = column.sel;
  const auto* validity = column.validity;
  irs::Resolve(rows, [&]<bool kRows> IRS_FORCE_INLINE {
    irs::Resolve(sel, [&]<bool kSel> IRS_FORCE_INLINE {
      irs::Resolve(validity, [&]<bool kNulls> IRS_FORCE_INLINE {
        for (idx_t i = 0; i < count; ++i) {
          const idx_t row = kRows ? rows[begin + i] : begin + i;
          const idx_t idx = kSel ? sel[row] : row;
          f(i, data[idx], !kNulls || IsValid(validity, idx));
        }
      });
    });
  });
}

template<hash_t Column::* kValue>
const hash_t* LoadConstant(const Column& column, const sel_t*, idx_t,
                           idx_t count, hash_t* out) {
  std::fill_n(out, count, column.*kValue);
  return out;
}

template<typename T>
const hash_t* LoadWords(const Column& column, const sel_t* rows, idx_t begin,
                        idx_t count, hash_t* out) {
  if constexpr (sizeof(T) == sizeof(hash_t) && std::is_integral_v<T>) {
    if (!rows && !column.sel && !column.validity) {
      return ValuesOf<hash_t>(column) + begin;
    }
  }
  ForEachRow<T>(column, rows, begin, count,
                [&](idx_t i, T value, bool valid) IRS_FORCE_INLINE {
                  out[i] =
                    valid ? stable::WordOf(value) : VectorOperations::kNullHash;
                });
  return out;
}

template<typename T>
const hash_t* HashWordsOf(const Column& column, const sel_t* rows, idx_t begin,
                          idx_t count, hash_t* out) {
  ABSL_CACHELINE_ALIGNED hash_t words[kChunk];
  kKernels.hash_words(LoadWords<T>(column, rows, begin, count, words), count,
                      out);
  PatchNulls(column, rows, begin, count, out);
  return out;
}

template<typename T>
const hash_t* LoadHashes(const Column& column, const sel_t* rows, idx_t begin,
                         idx_t count, hash_t* out) {
  ForEachRow<T>(column, rows, begin, count,
                [&](idx_t i, const T& value, bool valid) IRS_FORCE_INLINE {
                  out[i] = valid ? absl::StableHash(value)
                                 : VectorOperations::kNullHash;
                });
  return out;
}

template<typename T>
const hash_t* LoadBlocks(const Column& column, const sel_t* rows, idx_t begin,
                         idx_t count, hash_t* out) {
  static_assert(sizeof(T) == 2 * sizeof(uint64_t));
  if (rows || column.sel) {
    return LoadHashes<T>(column, rows, begin, count, out);
  }
  kKernels.hash_blocks(ValuesOf<uint64_t>(column) + 2 * begin, count, out);
  PatchNulls(column, rows, begin, count, out);
  return out;
}

void LoadInto(Load load, const Column& column, const sel_t* rows, idx_t begin,
              idx_t count, hash_t* out) {
  const auto* loaded = load(column, rows, begin, count, out);
  if (loaded != out) {
    std::copy_n(loaded, count, out);
  }
}

void HashChunk(std::span<const Column> columns, const sel_t* rows, idx_t begin,
               idx_t count, hash_t* out) {
  if (columns.size() == 1) {
    LoadInto(columns[0].hashes, columns[0], rows, begin, count, out);
    return;
  }
  ABSL_CACHELINE_ALIGNED hash_t buffers[stable::kGroupWords][kChunk];
  const hash_t* words[stable::kGroupWords + 1];
  idx_t used = 0;
  for (const auto& column : columns) {
    if (used == stable::kGroupWords) {
      kKernels.hash_groups(words, used, count, out);
      words[0] = out;
      used = 1;
    }
    words[used] = column.words(column, rows, begin, count, buffers[used]);
    ++used;
  }
  words[used] = kZeros;
  kKernels.hash_groups(words, used, count, out);
}

const hash_t* StructHashes(const Column& column, const sel_t* rows, idx_t begin,
                           idx_t count, hash_t* out) {
  StackDepth::Check();
  if (column.children.empty()) {
    std::fill_n(out, count, stable::HashBytes(nullptr, 0));
  } else {
    HashChunk(column.children, rows, begin, count, out);
  }
  PatchNulls(column, rows, begin, count, out);
  return out;
}

template<bool kArray>
const hash_t* ElementHashes(const Column& column, const sel_t* rows,
                            idx_t begin, idx_t count, hash_t* out) {
  for (idx_t i = 0; i < count; ++i) {
    const idx_t idx = RowAt(column.sel, RowAt(rows, begin + i));
    if (column.validity && !IsValid(column.validity, idx)) {
      out[i] = VectorOperations::kNullHash;
      continue;
    }
    const auto [offset, length] = [&] -> std::pair<idx_t, idx_t> {
      if constexpr (kArray) {
        return {idx * column.array_size, column.array_size};
      } else {
        const auto& entry = ValuesOf<list_entry_t>(column)[idx];
        return {entry.offset, entry.length};
      }
    }();
    out[i] =
      stable::HashBytes(reinterpret_cast<const char*>(column.elements + offset),
                        length * sizeof(hash_t));
  }
  return out;
}

idx_t UsedRows(const Column& column, const sel_t* rows, idx_t count) {
  if (!rows && !column.sel) {
    return count;
  }
  idx_t used = 0;
  for (idx_t i = 0; i < count; ++i) {
    used = std::max(used, RowAt(column.sel, RowAt(rows, i)) + 1);
  }
  return used;
}

void Prepare(Column& column, const Vector& vector, const sel_t* rows,
             idx_t count, NestedColumns& nested);

void PrepareElements(Column& column, const Vector& child, idx_t size,
                     NestedColumns& nested) {
  if (size == 0) {
    return;
  }
  Column elements{};
  Prepare(elements, child, nullptr, size, nested);
  auto hashes = std::make_unique_for_overwrite<hash_t[]>(size);
  for (idx_t begin = 0; begin < size; begin += kChunk) {
    LoadInto(elements.words, elements, nullptr, begin,
             std::min(kChunk, size - begin), hashes.get() + begin);
  }
  column.elements = nested.elements.emplace_back(std::move(hashes)).get();
}

template<typename T>
void SetWords(Column& column) {
  column.words = &LoadWords<T>;
  column.hashes = &HashWordsOf<T>;
}

void SetHashes(Column& column, Load load) {
  column.words = load;
  column.hashes = load;
}

void SetLoads(Column& column, const Vector& vector, const sel_t* rows,
              idx_t count, NestedColumns& nested) {
  switch (vector.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      return SetWords<int8_t>(column);
    case PhysicalType::UINT8:
      return SetWords<uint8_t>(column);
    case PhysicalType::INT16:
      return SetWords<int16_t>(column);
    case PhysicalType::UINT16:
      return SetWords<uint16_t>(column);
    case PhysicalType::INT32:
      return SetWords<int32_t>(column);
    case PhysicalType::UINT32:
      return SetWords<uint32_t>(column);
    case PhysicalType::INT64:
      return SetWords<int64_t>(column);
    case PhysicalType::UINT64:
      return SetWords<uint64_t>(column);
    case PhysicalType::FLOAT:
      return SetWords<float>(column);
    case PhysicalType::DOUBLE:
      return SetWords<double>(column);
    case PhysicalType::INT128:
      return SetHashes(column, &LoadBlocks<hugeint_t>);
    case PhysicalType::UINT128:
      return SetHashes(column, &LoadBlocks<uhugeint_t>);
    case PhysicalType::INTERVAL:
      return SetHashes(column, &LoadHashes<interval_t>);
    case PhysicalType::VARCHAR:
      return SetHashes(column, &LoadHashes<string_t>);
    case PhysicalType::STRUCT: {
      const auto& entries = StructVector::GetEntries(vector);
      std::vector<Column> children(entries.size());
      for (idx_t i = 0; i < entries.size(); ++i) {
        Prepare(children[i], entries[i], rows, count, nested);
      }
      column.children = nested.children.emplace_back(std::move(children));
      return SetHashes(column, &StructHashes);
    }
    case PhysicalType::LIST:
      PrepareElements(column, ListVector::GetChild(vector),
                      ListVector::GetListSize(vector), nested);
      return SetHashes(column, &ElementHashes<false>);
    case PhysicalType::ARRAY:
      column.array_size = ArrayType::GetSize(vector.GetType());
      PrepareElements(column, ArrayVector::GetChild(vector),
                      UsedRows(column, rows, count) * column.array_size,
                      nested);
      return SetHashes(column, &ElementHashes<true>);
    default:
      throw InvalidTypeException(vector.GetType(), "Invalid type for hash");
  }
}

void Prepare(Column& column, const Vector& vector, const sel_t* rows,
             idx_t count, NestedColumns& nested) {
  StackDepth::Check();
  const auto vector_type = vector.GetVectorType();
  const auto* values = &vector;
  if (vector_type == VectorType::DICTIONARY_VECTOR) {
    column.sel = DictionaryVector::SelVector(vector).data();
    if (DictionaryVector::CanCacheHashes(vector)) {
      column.data =
        FlatVector::GetData(DictionaryVector::GetCachedHashes(vector));
      return SetHashes(column, &LoadWords<hash_t>);
    }
    values = &DictionaryVector::Child(vector);
  }
  if (vector_type != VectorType::CONSTANT_VECTOR &&
      values->GetVectorType() != VectorType::FLAT_VECTOR) {
    values->Flatten();
  }
  column.data = FlatVector::GetData(*values);
  column.validity = values->Buffer().GetValidityMask().GetData();
  if (vector_type != VectorType::CONSTANT_VECTOR) {
    SetLoads(column, vector, rows, count, nested);
  } else {
    SetLoads(column, vector, nullptr, 1, nested);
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
  const auto* rows = rsel ? rsel->data() : nullptr;
  NestedColumns nested;
  absl::InlinedVector<Column, stable::kGroupWords> columns(vectors.size());
  for (idx_t i = 0; i < vectors.size(); ++i) {
    Prepare(columns[i], vectors[i], rows, count, nested);
  }
  if (absl::c_all_of(vectors, [](const Vector& vector) {
        return vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
      })) {
    hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(hashes, count_t(count));
    HashChunk(columns, nullptr, 0, 1, ConstantVector::GetData<hash_t>(hashes));
    return;
  }
  hashes.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(hashes, count_t(count));
  auto* out = FlatVector::GetDataMutable<hash_t>(hashes);
  for (idx_t begin = 0; begin < count; begin += kChunk) {
    const idx_t chunk = std::min(kChunk, count - begin);
    if (!rows) {
      HashChunk(columns, nullptr, begin, chunk, out + begin);
      continue;
    }
    ABSL_CACHELINE_ALIGNED hash_t selected[kChunk];
    HashChunk(columns, rows, begin, chunk, selected);
    for (idx_t i = 0; i < chunk; ++i) {
      out[rows[begin + i]] = selected[i];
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
