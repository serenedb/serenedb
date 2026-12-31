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

#include "iresearch/types/hash.hpp"

#include <algorithm>
#include <atomic>

#include "iresearch/types/null_value.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/compiler.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/prefetch.hpp"
#include "iresearch/utils/system/stack_depth.hpp"
#include "iresearch/vector/array.hpp"
#include "iresearch/vector/constant.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/map.hpp"
#include "iresearch/vector/operations/operations.hpp"
#include "iresearch/vector/struct.hpp"

namespace duckdb {
namespace {

struct HashOp {
  static const hash_t NULL_HASH = 0xbf58476d1ce4e5b9;

  template<typename T>
  static hash_t Operation(T input, bool is_null) {
    return is_null ? NULL_HASH : duckdb::Hash<T>(input);
  }
};

struct CachedHashOp {
  template<typename T>
  static hash_t Operation(T) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_INTERNAL_ERROR),
      ERR_MSG("CachedHashOp::Operation called on non-hash input"));
  }
};

template<>
hash_t CachedHashOp::Operation(hash_t input) {
  return input;
}

constexpr hash_t kCombineFactor = 0xd6e8feb86659fd93U;

hash_t CombineHashScalar(hash_t a, hash_t b) {
  a ^= a >> 32;
  a *= kCombineFactor;
  return a ^ b;
}

template<bool HAS_RSEL, bool HAS_SEL_VECTOR, typename T,
         bool INPUT_IS_ALREADY_HASH>
void TightLoopHash(const T* IRS_RESTRICT ldata,
                   hash_t* IRS_RESTRICT result_data,
                   const SelectionVector* rsel, idx_t count,
                   const SelectionVector* IRS_RESTRICT sel_vector,
                   const ValidityMask& mask) {
  if (mask.CanHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index_unsafe(i) : i;
      auto idx = HAS_SEL_VECTOR ? sel_vector->get_index_unsafe(ridx) : ridx;
      result_data[ridx] =
        INPUT_IS_ALREADY_HASH
          ? CachedHashOp::Operation(ldata[idx])
          : HashOp::Operation(ldata[idx], !mask.RowIsValidUnsafe(idx));
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index_unsafe(i) : i;
      auto idx = HAS_SEL_VECTOR ? sel_vector->get_index_unsafe(ridx) : ridx;
      result_data[ridx] = INPUT_IS_ALREADY_HASH
                            ? CachedHashOp::Operation(ldata[idx])
                            : duckdb::Hash<T>(ldata[idx]);
    }
  }
}

template<bool HAS_RSEL, typename T, bool INPUT_IS_ALREADY_HASH = false>
void TemplatedLoopHash(const Vector& input, Vector& result,
                       const SelectionVector* rsel, idx_t count) {
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    result.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(result, count_t(count));

    auto ldata = ConstantVector::GetData<T>(input);
    auto result_data = ConstantVector::GetData<hash_t>(result);
    *result_data = INPUT_IS_ALREADY_HASH
                     ? CachedHashOp::Operation(*ldata)
                     : HashOp::Operation(*ldata, ConstantVector::IsNull(input));
  } else {
    result.SetVectorType(VectorType::FLAT_VECTOR);
    FlatVector::SetSize(result, count_t(count));

    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);

    if (idata.sel->IsSet()) {
      TightLoopHash<HAS_RSEL, true, T, INPUT_IS_ALREADY_HASH>(
        UnifiedVectorFormat::GetData<T>(idata),
        FlatVector::GetDataMutable<hash_t>(result), rsel, count, idata.sel,
        idata.validity);
    } else {
      TightLoopHash<HAS_RSEL, false, T, INPUT_IS_ALREADY_HASH>(
        UnifiedVectorFormat::GetData<T>(idata),
        FlatVector::GetDataMutable<hash_t>(result), rsel, count, idata.sel,
        idata.validity);
    }
  }
}

template<bool HAS_RSEL, bool FIRST_HASH>
void StructLoopHash(const Vector& input, Vector& hashes,
                    const SelectionVector* rsel, idx_t count) {
  StackDepth::Check();
  const auto& children = StructVector::GetEntries(input);

  if (children.empty()) {
    // an empty struct has no fields to hash: for the first hash every row gets
    // the same constant value.
    if constexpr (FIRST_HASH) {
      hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
      FlatVector::SetSize(hashes, count_t(count));
      *ConstantVector::GetData<hash_t>(hashes) =
        0x9e3779b97f4a7c15ULL;  // some (arbitrary) constant
    }
    return;
  }
  idx_t col_no = 0;
  if constexpr (HAS_RSEL) {
    if constexpr (FIRST_HASH) {
      VectorOperations::Hash(children[col_no++], hashes, *rsel, count);
    } else {
      VectorOperations::CombineHash(hashes, children[col_no++], *rsel, count);
    }
    while (col_no < children.size()) {
      VectorOperations::CombineHash(hashes, children[col_no++], *rsel, count);
    }
  } else {
    if constexpr (FIRST_HASH) {
      VectorOperations::Hash(children[col_no++], hashes, count);
    } else {
      VectorOperations::CombineHash(hashes, children[col_no++], count);
    }
    while (col_no < children.size()) {
      VectorOperations::CombineHash(hashes, children[col_no++], count);
    }
  }
}

template<bool HAS_RSEL, bool FIRST_HASH>
hash_t* GetRowHashes(Vector& hashes, const SelectionVector* rsel, idx_t count) {
  const bool combines_constant =
    !FIRST_HASH && hashes.GetVectorType() == VectorType::CONSTANT_VECTOR;
  const hash_t constant_hash =
    combines_constant ? *ConstantVector::GetData<hash_t>(hashes) : 0;
  hashes.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(hashes, count_t(count));
  auto hdata = FlatVector::GetDataMutable<hash_t>(hashes);
  if (combines_constant) {
    for (idx_t i = 0; i < count; i++) {
      hdata[HAS_RSEL ? rsel->get_index(i) : i] = constant_hash;
    }
  }
  return hdata;
}

template<typename OP, bool HAS_RSEL, bool FIRST_HASH>
void NestedLoopHash(const Vector& input, Vector& hashes,
                    const SelectionVector* rsel, idx_t count) {
  StackDepth::Check();
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      (FIRST_HASH || hashes.GetVectorType() == VectorType::CONSTANT_VECTOR)) {
    hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
    FlatVector::SetSize(hashes, count_t(count));
    OP::template Operation<false, FIRST_HASH>(
      input, ConstantVector::GetData<hash_t>(hashes), nullptr, 1);
    return;
  }
  OP::template Operation<HAS_RSEL, FIRST_HASH>(
    input, GetRowHashes<HAS_RSEL, FIRST_HASH>(hashes, rsel, count), rsel,
    count);
}

struct ListHashOp {
  template<bool HAS_RSEL, bool FIRST_HASH>
  static void Operation(const Vector& input, hash_t* hdata,
                        const SelectionVector* rsel, idx_t count) {
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);
    const auto ldata = UnifiedVectorFormat::GetData<list_entry_t>(idata);

    // Hash the children into a temporary
    const auto& child = ListVector::GetChild(input);
    const auto child_count = ListVector::GetListSize(input);

    Vector child_hashes(LogicalType::HASH, child_count);
    if (child_count > 0) {
      VectorOperations::Hash(child, child_hashes, child_count);
      child_hashes.Flatten();
    }
    auto chdata = FlatVector::GetDataMutable<hash_t>(child_hashes);

    // Reduce the number of entries to check to the non-empty ones
    SelectionVector unprocessed(count);
    SelectionVector cursor(HAS_RSEL ? STANDARD_VECTOR_SIZE : count);
    idx_t remaining = 0;
    for (idx_t i = 0; i < count; ++i) {
      const idx_t ridx = HAS_RSEL ? rsel->get_index(i) : i;
      const auto lidx = idata.sel->get_index(ridx);
      const auto& entry = ldata[lidx];
      if (idata.validity.RowIsValid(lidx) && entry.length > 0) {
        unprocessed.set_index(remaining++, ridx);
        cursor.set_index(ridx, entry.offset);
      } else if constexpr (FIRST_HASH) {
        hdata[ridx] = HashOp::NULL_HASH;
      }
      // Empty or NULL non-first elements have no effect.
    }

    count = remaining;
    if (count == 0) {
      return;
    }

    // Merge the first position hash into the main hash
    idx_t position = 1;
    if constexpr (FIRST_HASH) {
      remaining = 0;
      for (idx_t i = 0; i < count; ++i) {
        const auto ridx = unprocessed.get_index(i);
        const auto cidx = cursor.get_index(ridx);
        hdata[ridx] = chdata[cidx];

        const auto lidx = idata.sel->get_index(ridx);
        const auto& entry = ldata[lidx];
        if (entry.length > position) {
          // Entry still has values to hash
          unprocessed.set_index(remaining++, ridx);
          cursor.set_index(ridx, cidx + 1);
        }
      }
      count = remaining;
      if (count == 0) {
        return;
      }
      ++position;
    }

    // Combine the hashes for the remaining positions until there are none left
    for (;; ++position) {
      remaining = 0;
      for (idx_t i = 0; i < count; ++i) {
        const auto ridx = unprocessed.get_index(i);
        const auto cidx = cursor.get_index(ridx);
        hdata[ridx] = CombineHashScalar(hdata[ridx], chdata[cidx]);

        const auto lidx = idata.sel->get_index(ridx);
        const auto& entry = ldata[lidx];
        if (entry.length > position) {
          // Entry still has values to hash
          unprocessed.set_index(remaining++, ridx);
          cursor.set_index(ridx, cidx + 1);
        }
      }

      count = remaining;
      if (count == 0) {
        break;
      }
    }
  }
};

struct ArrayHashOp {
  template<bool HAS_RSEL, bool FIRST_HASH>
  static void Operation(const Vector& input, hash_t* hdata,
                        const SelectionVector* rsel, idx_t count) {
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);

    // Hash the children into a temporary
    const auto& child = ArrayVector::GetChild(input);
    auto array_size = ArrayType::GetSize(input.GetType());

    auto is_flat = input.GetVectorType() == VectorType::FLAT_VECTOR;
    auto is_constant = input.GetVectorType() == VectorType::CONSTANT_VECTOR;

    if (!HAS_RSEL && (is_flat || is_constant)) {
      // Fast path for contiguous vectors with no selection vector
      auto child_count = array_size * (is_constant ? 1 : count);

      Vector child_hashes(LogicalType::HASH, child_count);
      VectorOperations::Hash(child, child_hashes, child_count);
      child_hashes.Flatten();
      auto chdata = FlatVector::GetDataMutable<hash_t>(child_hashes);

      for (idx_t i = 0; i < count; i++) {
        auto lidx = idata.sel->get_index(i);
        if (idata.validity.RowIsValid(lidx)) {
          if constexpr (FIRST_HASH) {
            hdata[i] = 0;
          }
          for (idx_t j = 0; j < array_size; j++) {
            auto offset = lidx * array_size + j;
            hdata[i] = CombineHashScalar(hdata[i], chdata[offset]);
          }
        } else if constexpr (FIRST_HASH) {
          hdata[i] = HashOp::NULL_HASH;
        }
      }
    } else {
      // Hash the arrays one-by-one
      SelectionVector array_sel(array_size);
      Vector array_hashes(LogicalType::HASH, array_size);
      for (idx_t i = 0; i < count; i++) {
        const auto ridx = HAS_RSEL ? rsel->get_index(i) : i;
        const auto lidx = idata.sel->get_index(ridx);

        if (idata.validity.RowIsValid(lidx)) {
          // Create a selection vector for the array
          for (idx_t j = 0; j < array_size; j++) {
            array_sel.set_index(j, lidx * array_size + j);
          }

          // Hash the array slice
          Vector dict_vec(child, array_sel, array_size);
          VectorOperations::Hash(dict_vec, array_hashes, array_size);
          auto ahdata = FlatVector::GetDataMutable<hash_t>(array_hashes);

          if constexpr (FIRST_HASH) {
            hdata[ridx] = 0;
          }
          // Combine the hashes of the array
          for (idx_t j = 0; j < array_size; j++) {
            hdata[ridx] = CombineHashScalar(hdata[ridx], ahdata[j]);
            // Clear the hash for the next iteration
            ahdata[j] = 0;
          }
        } else if constexpr (FIRST_HASH) {
          hdata[ridx] = HashOp::NULL_HASH;
        }
      }
    }
  }
};

template<bool HAS_RSEL>
void HashTypeSwitch(const Vector& input, Vector& result,
                    const SelectionVector* rsel, idx_t count) {
  D_ASSERT(result.GetType().id() == LogicalType::HASH);
  irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    input.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      TemplatedLoopHash<HAS_RSEL, T>(input, result, rsel, count);
    },
    [&] {
      switch (input.GetType().InternalType()) {
        case PhysicalType::STRUCT:
          StructLoopHash<HAS_RSEL, true>(input, result, rsel, count);
          break;
        case PhysicalType::LIST:
          NestedLoopHash<ListHashOp, HAS_RSEL, true>(input, result, rsel,
                                                     count);
          break;
        case PhysicalType::ARRAY:
          NestedLoopHash<ArrayHashOp, HAS_RSEL, true>(input, result, rsel,
                                                      count);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Invalid Type [", input.GetType().ToString(),
                                  "]: Invalid type for hash"));
      }
    });
}

template<bool HAS_RSEL, typename T, bool INPUT_IS_ALREADY_HASH>
void TightLoopCombineHashConstant(
  const T* IRS_RESTRICT ldata, hash_t constant_hash,
  hash_t* IRS_RESTRICT hash_data, const SelectionVector* rsel, idx_t count,
  const SelectionVector* IRS_RESTRICT sel_vector, const ValidityMask& mask) {
  if (mask.CanHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index(i) : i;
      auto idx = sel_vector->get_index(ridx);
      auto other_hash =
        INPUT_IS_ALREADY_HASH
          ? CachedHashOp::Operation(ldata[idx])
          : HashOp::Operation(ldata[idx], !mask.RowIsValid(idx));
      hash_data[ridx] = CombineHashScalar(constant_hash, other_hash);
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index(i) : i;
      auto idx = sel_vector->get_index(ridx);
      auto other_hash = INPUT_IS_ALREADY_HASH
                          ? CachedHashOp::Operation(ldata[idx])
                          : duckdb::Hash<T>(ldata[idx]);
      hash_data[ridx] = CombineHashScalar(constant_hash, other_hash);
    }
  }
}

template<bool HAS_RSEL, bool HAS_SEL, typename T, bool INPUT_IS_ALREADY_HASH>
inline void TightLoopCombineHash(
  const T* IRS_RESTRICT ldata, hash_t* IRS_RESTRICT const hash_data,
  const SelectionVector* IRS_RESTRICT const rsel, const idx_t count,
  const SelectionVector* IRS_RESTRICT const sel_vector,
  const ValidityMask& mask) {
  if (mask.CanHaveNull()) {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index_unsafe(i) : i;
      auto idx = HAS_SEL ? sel_vector->get_index_unsafe(ridx) : ridx;
      auto other_hash =
        INPUT_IS_ALREADY_HASH
          ? CachedHashOp::Operation(ldata[idx])
          : HashOp::Operation(ldata[idx], !mask.RowIsValid(idx));
      hash_data[ridx] = CombineHashScalar(hash_data[ridx], other_hash);
    }
  } else {
    for (idx_t i = 0; i < count; i++) {
      auto ridx = HAS_RSEL ? rsel->get_index_unsafe(i) : i;
      auto idx = HAS_SEL ? sel_vector->get_index_unsafe(ridx) : ridx;
      auto other_hash = INPUT_IS_ALREADY_HASH
                          ? CachedHashOp::Operation(ldata[idx])
                          : duckdb::Hash<T>(ldata[idx]);
      hash_data[ridx] = CombineHashScalar(hash_data[ridx], other_hash);
    }
  }
}

template<bool HAS_RSEL, typename T, bool INPUT_IS_ALREADY_HASH = false>
void TemplatedLoopCombineHash(const Vector& input, Vector& hashes,
                              const SelectionVector* rsel, idx_t count) {
  if (input.GetVectorType() == VectorType::CONSTANT_VECTOR &&
      hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    auto ldata = ConstantVector::GetData<T>(input);
    auto hash_data = ConstantVector::GetData<hash_t>(hashes);

    auto other_hash =
      INPUT_IS_ALREADY_HASH
        ? CachedHashOp::Operation(*ldata)
        : HashOp::Operation(*ldata, ConstantVector::IsNull(input));
    *hash_data = CombineHashScalar(*hash_data, other_hash);
  } else {
    UnifiedVectorFormat idata;
    input.ToUnifiedFormat(idata);
    if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      // mix constant with non-constant, first get the constant value
      auto constant_hash = *ConstantVector::GetData<hash_t>(hashes);
      // now re-initialize the hashes vector to an empty flat vector
      hashes.SetVectorType(VectorType::FLAT_VECTOR);
      FlatVector::SetSize(hashes, count_t(count));
      TightLoopCombineHashConstant<HAS_RSEL, T, INPUT_IS_ALREADY_HASH>(
        UnifiedVectorFormat::GetData<T>(idata), constant_hash,
        FlatVector::GetDataMutable<hash_t>(hashes), rsel, count, idata.sel,
        idata.validity);
    } else {
      D_ASSERT(hashes.GetVectorType() == VectorType::FLAT_VECTOR);
      if (idata.sel->IsSet()) {
        TightLoopCombineHash<HAS_RSEL, true, T, INPUT_IS_ALREADY_HASH>(
          UnifiedVectorFormat::GetData<T>(idata),
          FlatVector::GetDataMutable<hash_t>(hashes), rsel, count, idata.sel,
          idata.validity);
      } else {
        TightLoopCombineHash<HAS_RSEL, false, T, INPUT_IS_ALREADY_HASH>(
          UnifiedVectorFormat::GetData<T>(idata),
          FlatVector::GetDataMutable<hash_t>(hashes), rsel, count, idata.sel,
          idata.validity);
      }
    }
  }
}

template<bool HAS_RSEL>
void CombineHashTypeSwitch(Vector& hashes, const Vector& input,
                           const SelectionVector* rsel, idx_t count) {
  D_ASSERT(hashes.GetType().id() == LogicalType::HASH);
  irs::ResolveOr<PrimitiveTypes::BoolAsByte>(
    input.GetType().InternalType(),
    [&]<typename T> IRS_FORCE_INLINE {
      TemplatedLoopCombineHash<HAS_RSEL, T>(input, hashes, rsel, count);
    },
    [&] {
      switch (input.GetType().InternalType()) {
        case PhysicalType::STRUCT:
          StructLoopHash<HAS_RSEL, false>(input, hashes, rsel, count);
          break;
        case PhysicalType::LIST:
          NestedLoopHash<ListHashOp, HAS_RSEL, false>(input, hashes, rsel,
                                                      count);
          break;
        case PhysicalType::ARRAY:
          NestedLoopHash<ArrayHashOp, HAS_RSEL, false>(input, hashes, rsel,
                                                       count);
          break;
        default:
          THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                          ERR_MSG("Invalid Type [", input.GetType().ToString(),
                                  "]: Invalid type for hash"));
      }
    });
}

}  // namespace

static hash_t HashOnce(hash_t& known, const string_t& text,
                       const bool is_null) {
  const std::atomic_ref kept(known);
  auto hash = kept.load(std::memory_order_relaxed);
  if (hash == 0) {
    hash = HashOp::Operation(text, is_null);
    kept.store(hash, std::memory_order_relaxed);
  }
  return hash;
}

Vector& TextHashes::Get(const Vector& texts, const bool all) {
  std::call_once(made, [&] {
    hashes = std::make_unique<Vector>(LogicalType::HASH, text_count);
    if (all) {
      VectorOperations::Hash(texts, *hashes);
      complete.store(true, std::memory_order_release);
    } else {
      FlatVector::SetSize(*hashes, count_t(text_count));
      std::fill_n(FlatVector::GetDataMutable<hash_t>(*hashes), text_count, 0);
    }
  });
  if (all && !AreComplete()) {
    const auto known = FlatVector::GetDataMutable<hash_t>(*hashes);
    const auto strings = FlatVector::GetData<string_t>(texts);
    const auto& validity = FlatVector::Validity(texts);
    for (idx_t entry = 0; entry < text_count; entry++) {
      HashOnce(known[entry], strings[entry], !validity.RowIsValid(entry));
    }
    complete.store(true, std::memory_order_release);
  }
  return *hashes;
}

template<bool HAS_RSEL, bool COMBINES>
static bool HashKeptTexts(const Vector& input, Vector& result,
                          const SelectionVector* rsel, const idx_t count) {
  auto kept = DictionaryVector::KeptHashes(input);
  if (!kept) {
    return false;
  }
  const auto& texts = DictionaryVector::Child(input);
  const auto& entries = DictionaryVector::SelVector(input);
  const auto is_slice = DictionaryVector::DictionaryId(input).empty();
  const auto asks_for_few = 4 * count * kept->vector_count < kept->text_count;
  auto& hashes =
    kept->Get(texts, !entries.IsSet() || (!is_slice && !asks_for_few));
  if (kept->AreComplete()) {
    const Vector input_hashes(hashes, entries, count);
    if constexpr (COMBINES) {
      TemplatedLoopCombineHash<HAS_RSEL, hash_t, true>(input_hashes, result,
                                                       rsel, count);
    } else {
      TemplatedLoopHash<HAS_RSEL, hash_t, true>(input_hashes, result, rsel,
                                                count);
    }
    return true;
  }
  const auto known = FlatVector::GetDataMutable<hash_t>(hashes);
  const auto strings = FlatVector::GetData<string_t>(texts);
  const auto& validity = FlatVector::Validity(texts);
  const auto has_null = validity.CanHaveNull();
  if (!is_slice) {
    for (idx_t i = 0; i < count; i++) {
      const auto entry =
        entries.get_index_unsafe(HAS_RSEL ? rsel->get_index_unsafe(i) : i);
      if (std::atomic_ref(known[entry]).load(std::memory_order_relaxed) == 0) {
        irs::PrefetchTwoLines(strings[entry].GetData());
      }
    }
  }
  const auto row_hashes =
    GetRowHashes<HAS_RSEL, !COMBINES>(result, rsel, count);
  for (idx_t i = 0; i < count; i++) {
    const auto row = HAS_RSEL ? rsel->get_index_unsafe(i) : i;
    const auto entry = entries.get_index_unsafe(row);
    const auto hash = HashOnce(known[entry], strings[entry],
                               has_null && !validity.RowIsValidUnsafe(entry));
    row_hashes[row] =
      COMBINES ? CombineHashScalar(row_hashes[row], hash) : hash;
  }
  return true;
}

void VectorOperations::Hash(const Vector& input, Vector& result, idx_t count) {
  if (count == 0) {
    FlatVector::SetSize(result, count_t(0));
    return;
  }
  if (HashKeptTexts<false, false>(input, result, nullptr, count)) {
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    Vector input_hashes(DictionaryVector::GetCachedHashes(input),
                        DictionaryVector::SelVector(input), count);
    TemplatedLoopHash<false, hash_t, true>(input_hashes, result, nullptr,
                                           count);
  } else {
    HashTypeSwitch<false>(input, result, nullptr, count);
  }
}

void VectorOperations::Hash(const Vector& input, Vector& result,
                            const SelectionVector& sel, idx_t count) {
  if (HashKeptTexts<true, false>(input, result, &sel, count)) {
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    Vector input_hashes(DictionaryVector::GetCachedHashes(input),
                        DictionaryVector::SelVector(input), count);
    TemplatedLoopHash<true, hash_t, true>(input_hashes, result, &sel, count);
  } else {
    HashTypeSwitch<true>(input, result, &sel, count);
  }
}

void VectorOperations::CombineHash(Vector& hashes, const Vector& input,
                                   idx_t count) {
  if (HashKeptTexts<false, true>(input, hashes, nullptr, count)) {
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    Vector input_hashes(DictionaryVector::GetCachedHashes(input),
                        DictionaryVector::SelVector(input), count);
    TemplatedLoopCombineHash<false, hash_t, true>(input_hashes, hashes, nullptr,
                                                  count);
  } else {
    CombineHashTypeSwitch<false>(hashes, input, nullptr, count);
  }
}

void VectorOperations::CombineHash(Vector& hashes, const Vector& input,
                                   const SelectionVector& rsel, idx_t count) {
  if (HashKeptTexts<true, true>(input, hashes, &rsel, count)) {
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    Vector input_hashes(DictionaryVector::GetCachedHashes(input),
                        DictionaryVector::SelVector(input), count);
    TemplatedLoopCombineHash<true, hash_t, true>(input_hashes, hashes, &rsel,
                                                 count);
  } else {
    CombineHashTypeSwitch<true>(hashes, input, &rsel, count);
  }
}

void VectorOperations::UncombineHash(Vector& hashes, const Vector& last_hashes,
                                     const idx_t count) {
  static constexpr auto kInverse = [] {
    auto inverse = kCombineFactor;
    while (inverse * kCombineFactor != 1) {
      inverse *= 2 - inverse * kCombineFactor;
    }
    return inverse;
  }();
  auto* IRS_RESTRICT const combined =
    FlatVector::GetDataMutable<hash_t>(hashes);
  const auto* IRS_RESTRICT const last =
    FlatVector::GetData<hash_t>(last_hashes);
  for (idx_t i = 0; i < count; i++) {
    const auto mixed = (combined[i] ^ last[i]) * kInverse;
    combined[i] = mixed ^ (mixed >> 32);
  }
}

}  // namespace duckdb
