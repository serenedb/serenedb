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
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/types/value_operations.hpp"
#include "iresearch/utils/prefetch.hpp"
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
    throw InternalException("CachedHashOp::Operation called on non-hash input");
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
void TightLoopHash(const T* __restrict ldata, hash_t* __restrict result_data,
                   const SelectionVector* rsel, idx_t count,
                   const SelectionVector* __restrict sel_vector,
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
  const auto& children = StructVector::GetEntries(input);

  if (children.empty()) {
    // an empty struct has no fields to hash: for the first hash every row gets
    // the same constant value.
    if (FIRST_HASH) {
      hashes.SetVectorType(VectorType::CONSTANT_VECTOR);
      FlatVector::SetSize(hashes, count_t(count));
      *ConstantVector::GetData<hash_t>(hashes) =
        0x9e3779b97f4a7c15ULL;  // some (arbitrary) constant
    }
    return;
  }
  idx_t col_no = 0;
  if (HAS_RSEL) {
    if (FIRST_HASH) {
      VectorOperations::Hash(children[col_no++], hashes, *rsel, count);
    } else {
      VectorOperations::CombineHash(hashes, children[col_no++], *rsel, count);
    }
    while (col_no < children.size()) {
      VectorOperations::CombineHash(hashes, children[col_no++], *rsel, count);
    }
  } else {
    if (FIRST_HASH) {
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
      } else if (FIRST_HASH) {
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
    if (FIRST_HASH) {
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
          if (FIRST_HASH) {
            hdata[i] = 0;
          }
          for (idx_t j = 0; j < array_size; j++) {
            auto offset = lidx * array_size + j;
            hdata[i] = CombineHashScalar(hdata[i], chdata[offset]);
          }
        } else if (FIRST_HASH) {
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

          if (FIRST_HASH) {
            hdata[ridx] = 0;
          }
          // Combine the hashes of the array
          for (idx_t j = 0; j < array_size; j++) {
            hdata[ridx] = CombineHashScalar(hdata[ridx], ahdata[j]);
            // Clear the hash for the next iteration
            ahdata[j] = 0;
          }
        } else if (FIRST_HASH) {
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
  switch (input.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      TemplatedLoopHash<HAS_RSEL, int8_t>(input, result, rsel, count);
      break;
    case PhysicalType::INT16:
      TemplatedLoopHash<HAS_RSEL, int16_t>(input, result, rsel, count);
      break;
    case PhysicalType::INT32:
      TemplatedLoopHash<HAS_RSEL, int32_t>(input, result, rsel, count);
      break;
    case PhysicalType::INT64:
      TemplatedLoopHash<HAS_RSEL, int64_t>(input, result, rsel, count);
      break;
    case PhysicalType::UINT8:
      TemplatedLoopHash<HAS_RSEL, uint8_t>(input, result, rsel, count);
      break;
    case PhysicalType::UINT16:
      TemplatedLoopHash<HAS_RSEL, uint16_t>(input, result, rsel, count);
      break;
    case PhysicalType::UINT32:
      TemplatedLoopHash<HAS_RSEL, uint32_t>(input, result, rsel, count);
      break;
    case PhysicalType::UINT64:
      TemplatedLoopHash<HAS_RSEL, uint64_t>(input, result, rsel, count);
      break;
    case PhysicalType::INT128:
      TemplatedLoopHash<HAS_RSEL, hugeint_t>(input, result, rsel, count);
      break;
    case PhysicalType::UINT128:
      TemplatedLoopHash<HAS_RSEL, uhugeint_t>(input, result, rsel, count);
      break;
    case PhysicalType::FLOAT:
      TemplatedLoopHash<HAS_RSEL, float>(input, result, rsel, count);
      break;
    case PhysicalType::DOUBLE:
      TemplatedLoopHash<HAS_RSEL, double>(input, result, rsel, count);
      break;
    case PhysicalType::INTERVAL:
      TemplatedLoopHash<HAS_RSEL, interval_t>(input, result, rsel, count);
      break;
    case PhysicalType::VARCHAR:
      TemplatedLoopHash<HAS_RSEL, string_t>(input, result, rsel, count);
      break;
    case PhysicalType::STRUCT:
      StructLoopHash<HAS_RSEL, true>(input, result, rsel, count);
      break;
    case PhysicalType::LIST:
      NestedLoopHash<ListHashOp, HAS_RSEL, true>(input, result, rsel, count);
      break;
    case PhysicalType::ARRAY:
      NestedLoopHash<ArrayHashOp, HAS_RSEL, true>(input, result, rsel, count);
      break;
    default:
      throw InvalidTypeException(input.GetType(), "Invalid type for hash");
  }
}

template<bool HAS_RSEL, typename T, bool INPUT_IS_ALREADY_HASH>
void TightLoopCombineHashConstant(const T* __restrict ldata,
                                  hash_t constant_hash,
                                  hash_t* __restrict hash_data,
                                  const SelectionVector* rsel, idx_t count,
                                  const SelectionVector* __restrict sel_vector,
                                  const ValidityMask& mask) {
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
static inline void TightLoopCombineHash(
  const T* __restrict ldata, hash_t* __restrict const hash_data,
  const SelectionVector* __restrict const rsel, const idx_t count,
  const SelectionVector* __restrict const sel_vector,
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
  switch (input.GetType().InternalType()) {
    case PhysicalType::BOOL:
    case PhysicalType::INT8:
      TemplatedLoopCombineHash<HAS_RSEL, int8_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::INT16:
      TemplatedLoopCombineHash<HAS_RSEL, int16_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::INT32:
      TemplatedLoopCombineHash<HAS_RSEL, int32_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::INT64:
      TemplatedLoopCombineHash<HAS_RSEL, int64_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::UINT8:
      TemplatedLoopCombineHash<HAS_RSEL, uint8_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::UINT16:
      TemplatedLoopCombineHash<HAS_RSEL, uint16_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::UINT32:
      TemplatedLoopCombineHash<HAS_RSEL, uint32_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::UINT64:
      TemplatedLoopCombineHash<HAS_RSEL, uint64_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::INT128:
      TemplatedLoopCombineHash<HAS_RSEL, hugeint_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::UINT128:
      TemplatedLoopCombineHash<HAS_RSEL, uhugeint_t>(input, hashes, rsel,
                                                     count);
      break;
    case PhysicalType::FLOAT:
      TemplatedLoopCombineHash<HAS_RSEL, float>(input, hashes, rsel, count);
      break;
    case PhysicalType::DOUBLE:
      TemplatedLoopCombineHash<HAS_RSEL, double>(input, hashes, rsel, count);
      break;
    case PhysicalType::INTERVAL:
      TemplatedLoopCombineHash<HAS_RSEL, interval_t>(input, hashes, rsel,
                                                     count);
      break;
    case PhysicalType::VARCHAR:
      TemplatedLoopCombineHash<HAS_RSEL, string_t>(input, hashes, rsel, count);
      break;
    case PhysicalType::STRUCT:
      StructLoopHash<HAS_RSEL, false>(input, hashes, rsel, count);
      break;
    case PhysicalType::LIST:
      NestedLoopHash<ListHashOp, HAS_RSEL, false>(input, hashes, rsel, count);
      break;
    case PhysicalType::ARRAY:
      NestedLoopHash<ArrayHashOp, HAS_RSEL, false>(input, hashes, rsel, count);
      break;
    default:
      throw InvalidTypeException(input.GetType(), "Invalid type for hash");
  }
}

template<bool HAS_RSEL>
void HashTexts(const Vector& input, Vector& result, const SelectionVector* rsel,
               idx_t count) {
  const auto known = FlatVector::GetData<hash_t>(
    DictionaryVector::GetCachedHashes(input, rsel, count));
  result.SetVectorType(VectorType::FLAT_VECTOR);
  FlatVector::SetSize(result, count_t(count));
  TightLoopHash<HAS_RSEL, true, hash_t, true>(
    known, FlatVector::GetDataMutable<hash_t>(result), rsel, count,
    &DictionaryVector::SelVector(input), ValidityMask{});
}

template<bool HAS_RSEL>
void CombineTexts(const Vector& input, Vector& hashes,
                  const SelectionVector* rsel, idx_t count) {
  const auto known = FlatVector::GetData<hash_t>(
    DictionaryVector::GetCachedHashes(input, rsel, count));
  const auto& texts = DictionaryVector::SelVector(input);
  if (hashes.GetVectorType() == VectorType::CONSTANT_VECTOR) {
    const auto constant = *ConstantVector::GetData<hash_t>(hashes);
    hashes.SetVectorType(VectorType::FLAT_VECTOR);
    FlatVector::SetSize(hashes, count_t(count));
    TightLoopCombineHashConstant<HAS_RSEL, hash_t, true>(
      known, constant, FlatVector::GetDataMutable<hash_t>(hashes), rsel, count,
      &texts, ValidityMask{});
    return;
  }
  TightLoopCombineHash<HAS_RSEL, true, hash_t, true>(
    known, FlatVector::GetDataMutable<hash_t>(hashes), rsel, count, &texts,
    ValidityMask{});
}

}  // namespace

TextHashes::TextHashes(const idx_t size) : hashes(LogicalType::HASH, size) {
  FlatVector::SetSize(hashes, count_t(size));
  std::fill_n(FlatVector::GetDataMutable<hash_t>(hashes), size, 0);
}

TextHashes::TextHashes(const Vector& texts)
  : hashes(LogicalType::HASH, texts.size()), complete(true) {
  VectorOperations::Hash(texts, hashes);
}

static void HashIfUnknown(hash_t& known, const string_t& text,
                          const bool is_null) {
  const std::atomic_ref hash(known);
  if (auto unknown = hash.load(std::memory_order_acquire); unknown == 0) {
    hash.compare_exchange_strong(unknown, HashOp::Operation(text, is_null),
                                 std::memory_order_acq_rel);
  }
}

const Vector& TextHashes::GetAll(const Vector& texts) {
  if (complete.load(std::memory_order_acquire)) {
    return hashes;
  }
  const auto known = FlatVector::GetDataMutable<hash_t>(hashes);
  const auto strings = FlatVector::GetData<string_t>(texts);
  const auto& validity = FlatVector::Validity(texts);
  for (idx_t entry = 0; entry < hashes.size(); entry++) {
    HashIfUnknown(known[entry], strings[entry], !validity.RowIsValid(entry));
  }
  complete.store(true, std::memory_order_release);
  return hashes;
}

const Vector& TextHashes::Get(const Vector& texts,
                              const SelectionVector& entries,
                              const SelectionVector* rows, const idx_t count) {
  if (complete.load(std::memory_order_acquire)) {
    return hashes;
  }
  const auto known = FlatVector::GetDataMutable<hash_t>(hashes);
  const auto strings = FlatVector::GetData<string_t>(texts);
  const auto& validity = FlatVector::Validity(texts);
  const auto entry_of = [&](const idx_t i) {
    return entries.get_index(rows ? rows->get_index(i) : i);
  };
  bool knows_all = true;
  for (idx_t i = 0; i < count; i++) {
    const auto entry = entry_of(i);
    if (std::atomic_ref(known[entry]).load(std::memory_order_acquire) == 0) {
      irs::PrefetchTwoLines(strings[entry].GetData());
      knows_all = false;
    }
  }
  if (!knows_all) {
    for (idx_t i = 0; i < count; i++) {
      const auto entry = entry_of(i);
      HashIfUnknown(known[entry], strings[entry], !validity.RowIsValid(entry));
    }
  }
  return hashes;
}

void VectorOperations::Hash(const Vector& input, Vector& result, idx_t count) {
  if (count == 0) {
    FlatVector::SetSize(result, count_t(0));
    return;
  }
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    HashTexts<false>(input, result, nullptr, count);
  } else {
    HashTypeSwitch<false>(input, result, nullptr, count);
  }
}

void VectorOperations::Hash(const Vector& input, Vector& result,
                            const SelectionVector& sel, idx_t count) {
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    HashTexts<true>(input, result, &sel, count);
  } else {
    HashTypeSwitch<true>(input, result, &sel, count);
  }
}

void VectorOperations::Hash(const Vector& input, Vector& result) {
  Hash(input, result, input.size());
}

bool VectorOperations::HashIdentifies(const PhysicalType type) {
  return TypeIsConstantSize(type) && GetTypeIdSize(type) <= sizeof(hash_t);
}

bool VectorOperations::HashGivesValue(const PhysicalType type) {
  const bool negative_zero_hashes_like_zero =
    type == PhysicalType::FLOAT || type == PhysicalType::DOUBLE;
  return HashIdentifies(type) && !negative_zero_hashes_like_zero;
}

void VectorOperations::Unhash(const hash_t* hashes, const idx_t count,
                              Vector& values) {
  const auto type = values.GetType().InternalType();
  D_ASSERT(HashGivesValue(type));
  const auto unhash = [&]<typename T>(T* const numbers) {
    for (idx_t i = 0; i < count; i++) {
      numbers[i] = static_cast<T>(InvertMurmurHash64(hashes[i]));
    }
  };
  auto* const data = FlatVector::GetDataMutable(values);
  switch (GetTypeIdSize(type)) {
    case sizeof(uint8_t):
      return unhash(reinterpret_cast<uint8_t*>(data));
    case sizeof(uint16_t):
      return unhash(reinterpret_cast<uint16_t*>(data));
    case sizeof(uint32_t):
      return unhash(reinterpret_cast<uint32_t*>(data));
    default:
      return unhash(reinterpret_cast<uint64_t*>(data));
  }
}

void VectorOperations::CombineHash(Vector& hashes, const Vector& input,
                                   idx_t count) {
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    CombineTexts<false>(input, hashes, nullptr, count);
  } else {
    CombineHashTypeSwitch<false>(hashes, input, nullptr, count);
  }
}

void VectorOperations::CombineHash(Vector& hashes, const Vector& input,
                                   const SelectionVector& rsel, idx_t count) {
  if (input.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
      DictionaryVector::CanCacheHashes(input)) {
    CombineTexts<true>(input, hashes, &rsel, count);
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
  auto* __restrict const combined = FlatVector::GetDataMutable<hash_t>(hashes);
  const auto* __restrict const last = FlatVector::GetData<hash_t>(last_hashes);
  for (idx_t i = 0; i < count; i++) {
    const auto mixed = (combined[i] ^ last[i]) * kInverse;
    combined[i] = mixed ^ (mixed >> 32);
  }
}

}  // namespace duckdb
