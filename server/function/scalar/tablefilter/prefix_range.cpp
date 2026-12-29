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

#include <absl/strings/str_cat.h>

#include <array>
#include <bit>

#include "iresearch/io/buffer/manager.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/types/logical_type.hpp"
#include "iresearch/types/operator/subtract.hpp"
#include "iresearch/types/statistics/numeric.hpp"
#include "iresearch/types/statistics/propagate_result.hpp"
#include "iresearch/types/statistics/string.hpp"
#include "iresearch/types/uhugeint.hpp"
#include "iresearch/types/uhugeint_t.hpp"
#include "iresearch/utils/debug/d_assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/helper.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/memory/allocator.hpp"
#include "iresearch/utils/memory/optional_ptr.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/typedefs.hpp"
#include "iresearch/vector/selection.hpp"
#include "iresearch/vector/type.hpp"
#include "iresearch/vector/vector.hpp"
#include "server/execution/aggregate/ht_entry.hpp"
#include "server/execution/expression/state.hpp"
#include "server/function/scalar/tablefilter/filters.hpp"
#include "server/function/scalar/tablefilter/helpers.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/filter/state.hpp"

namespace duckdb {

static idx_t BitmapAllocationSize(idx_t word_count) {
  const auto size = word_count * sizeof(uint64_t) + 64;
  if (size < 64ULL * 1024 * 1024 || size > 4ULL * 1024 * 1024 * 1024) {
    return size;
  }
  const auto rounded = std::bit_ceil(size);
  // Reuse allocator size classes only when padding adds at most 1/16.
  return rounded - size <= size / 16 ? rounded : size;
}

idx_t PrefixRangeFilter::ExactBitmapSize(uhugeint_t span) {
  // LookupKeys uses 32-bit word indices.
  if (span.upper || (span.lower >> 6) > std::numeric_limits<uint32_t>::max()) {
    return 0;
  }
  return BitmapAllocationSize((span.lower >> 6) + 1);
}

static AllocatedData AllocateBitmap(ClientContext& context,
                                    const idx_t word_count,
                                    uint64_t*& bitmap_begin) {
  auto& allocator = BufferAllocator::Get(context);
  auto buffer = allocator.TryAllocateHuge(BitmapAllocationSize(word_count));
  bitmap_begin = reinterpret_cast<uint64_t*>(
    (64ULL + reinterpret_cast<uint64_t>(buffer.get())) & ~63ULL);
  std::fill_n(bitmap_begin, word_count, 0);
  return buffer;
}

struct PrefixRangeBitmapBuildState : public PrefixRangeFilter::BuildState {
  explicit PrefixRangeBitmapBuildState(AllocatedData data_p, uint64_t* bitmap_p)
    : data(std::move(data_p)), bitmap(bitmap_p) {}

  AllocatedData data;
  uint64_t* bitmap;
};

template<typename U>
class PrefixRangeBitmap {
 public:
  void Initialize(ClientContext& context, U min_p, U span_p, idx_t max_bits) {
    min = min_p;
    span = span_p;
    shift = 0;

    while ((span >> shift) >= max_bits) {
      shift++;
    }

    word_count = (UnsafeNumericCast<idx_t>(span >> shift) >> WORD_SHIFT) + 1;

    buf_.Reset();
    bitmap = nullptr;

    // Only mark initialized as true when local bitmaps are merged.
    initialized = false;
    dense = false;
  }

  std::unique_ptr<PrefixRangeBitmapBuildState> InitializeBuildState(
    ClientContext& context) const {
    D_ASSERT(word_count > 0);
    uint64_t* state_bitmap;
    auto state_data = AllocateBitmap(context, word_count, state_bitmap);
    return std::make_unique<PrefixRangeBitmapBuildState>(std::move(state_data),
                                                         state_bitmap);
  }

  template<bool PARALLEL>
  static void SetBit(uint64_t* state_bitmap, idx_t bit_idx) {
    const auto word_idx = bit_idx >> WORD_SHIFT;
    const auto mask = 1ULL << (bit_idx & WORD_MASK);
    if (PARALLEL) {
      // Shared build lanes are published only after every finalize task
      // completes.
      auto& slot =
        *reinterpret_cast<std::atomic<uint64_t>*>(&state_bitmap[word_idx]);
      slot.fetch_or(mask, std::memory_order_relaxed);
    } else {
      state_bitmap[word_idx] |= mask;
    }
  }

  template<typename T, typename CONVERTER, bool PARALLEL>
  void InsertKeys(Vector& keys, uint64_t* state_bitmap) const {
    for (const auto& entry : keys.template ValidValues<T>()) {
      const U y = CONVERTER::Convert(entry.GetValue()) - min;
      // All keys are in-range by construction, so the range check can be
      // omitted here.
      const U idx = y >> shift;
      SetBit<PARALLEL>(state_bitmap, UnsafeNumericCast<idx_t>(idx));
    }
  }

  void MergeBuildState(PrefixRangeBitmapBuildState& state) {
    const auto last_word_mask =
      ~uint64_t(0) >>
      (WORD_MASK - UnsafeNumericCast<idx_t>((span >> shift) & WORD_MASK));
    dense = true;
    if (!bitmap) {
      // Adopt the first completed lane instead of allocating and copying a
      // second bitmap.
      buf_ = std::move(state.data);
      bitmap = state.bitmap;
      // All bits are already present; one hole is enough to rule out a dense
      // bitmap.
      for (idx_t word_idx = 0; word_idx < word_count; word_idx++) {
        const auto expected =
          word_idx + 1 == word_count ? last_word_mask : ~uint64_t(0);
        if (bitmap[word_idx] != expected) {
          dense = false;
          break;
        }
      }
    } else {
      // Merge every word, even after finding a hole, so no keys from this lane
      // are lost.
      for (idx_t word_idx = 0; word_idx < word_count; word_idx++) {
        bitmap[word_idx] |= state.bitmap[word_idx];
        const auto expected =
          word_idx + 1 == word_count ? last_word_mask : ~uint64_t(0);
        dense &= bitmap[word_idx] == expected;
      }
    }
    initialized = true;
  }

  idx_t GetBuildStateSize() const { return BitmapAllocationSize(word_count); }

  template<typename T, typename CONVERTER>
  inline bool LookupOne(const Value& value) const {
    if (value.IsNull()) {
      return false;
    }

    const U comparable = CONVERTER::Convert(value.GetValueUnsafe<T>());
    const U y = comparable - min;
    if (dense) {
      return y <= span;
    }
    const U bit_idx = y >> shift;
    const uint8_t in_range = y <= span;
    const uint32_t word_idx = (bit_idx >> WORD_SHIFT) & (0U - in_range);
    const uint8_t bit = (bitmap[word_idx] >> (bit_idx & WORD_MASK)) & 1ULL;
    return bit & in_range;
  }

  template<typename T, typename CONVERTER>
  idx_t LookupKeys(Vector& keys, optional_ptr<const SelectionVector> sel,
                   SelectionVector& result_sel, idx_t count) const {
    const auto entries = keys.Values<T>();
    return irs::Resolve(
      sel && sel->IsSet(), [&]<bool HAS_SEL> IRS_FORCE_INLINE {
        return irs::Resolve(entries.CanHaveNull(), [&]<bool HAS_NULL> {
          const auto rows = HAS_SEL ? sel->data() : nullptr;
          const auto low = min;
          // Reads the distance of a row's key from the lower bound, and whether
          // the key is within the bounds.
          const auto read = [&entries, rows, low, range = span](
                              idx_t i, U& distance) IRS_FORCE_INLINE {
            const auto entry = entries[HAS_SEL ? rows[i] : i];
            distance = CONVERTER::Convert(entry.GetValueUnsafe()) - low;
            return (distance <= range) & (!HAS_NULL || entry.IsValid());
          };
          if (dense) {
            return LookupDense(read, result_sel, count);
          }
          if (ShouldPrefetch(read, count)) {
            return LookupPrefetched(read, result_sel, count);
          }
          return LookupSparse(read, result_sel, count);
        });
      });
  }

  template<typename READ>
  bool ShouldPrefetch(const READ& read, idx_t count) const {
    if (count < PREFETCH_MIN_COUNT ||
        word_count * sizeof(uint64_t) < PREFETCH_MIN_BYTES) {
      return false;
    }
    const auto step = std::max<idx_t>(count / 16, 1);
    idx_t min_word = word_count;
    idx_t max_word = 0;
    for (idx_t i = 0; i < count; i += step) {
      U distance;
      if (!read(i, distance)) {
        continue;
      }
      const auto word_idx =
        UnsafeNumericCast<idx_t>((distance >> shift) >> WORD_SHIFT);
      min_word = std::min(min_word, word_idx);
      max_word = std::max(max_word, word_idx);
      if (max_word - min_word >= PREFETCH_MIN_BYTES / sizeof(uint64_t)) {
        return true;
      }
    }
    return false;
  }

  template<typename READ>
  idx_t LookupDense(const READ& read, SelectionVector& result_sel,
                    idx_t count) const {
    // A bitmap with every bucket set is equivalent to its bounds.
    const auto result = result_sel.data();
    idx_t found_count = 0;
    for (idx_t i = 0; i < count; i++) {
      U distance;
      result[found_count] = UnsafeNumericCast<sel_t>(i);
      found_count += read(i, distance);
    }
    return found_count;
  }

  template<typename READ>
  idx_t LookupSparse(const READ& read, SelectionVector& result_sel,
                     idx_t count) const {
    const auto result = result_sel.data();
    const auto words = bitmap;
    const auto bucket_shift = shift;
    idx_t found_count = 0;
    for (idx_t i = 0; i < count; i++) {
      U distance;
      const uint32_t in_range = read(i, distance);
      const U bit_idx = distance >> bucket_shift;
      const auto word_idx =
        static_cast<uint32_t>(bit_idx >> WORD_SHIFT) & (0U - in_range);
      result[found_count] = UnsafeNumericCast<sel_t>(i);
      found_count += (words[word_idx] >> (bit_idx & WORD_MASK)) & in_range;
    }
    return found_count;
  }

  template<typename READ>
  idx_t LookupPrefetched(const READ& read, SelectionVector& result_sel,
                         idx_t count) const {
    std::array<uint8_t, STANDARD_VECTOR_SIZE> bit_offsets;
    std::array<uint32_t, STANDARD_VECTOR_SIZE> word_indices;
    std::array<uint8_t, STANDARD_VECTOR_SIZE> in_range;
    const auto result = result_sel.data();
    const auto words = bitmap;
    const auto bucket_shift = shift;
    idx_t found_count = 0;
    for (idx_t offset = 0; offset < count; offset += STANDARD_VECTOR_SIZE) {
      const auto batch_count =
        std::min<idx_t>(STANDARD_VECTOR_SIZE, count - offset);
      for (idx_t i = 0; i < batch_count; i++) {
        U distance;
        const uint32_t valid = read(offset + i, distance);
        const U bit_idx = distance >> bucket_shift;
        bit_offsets[i] = bit_idx & WORD_MASK;
        word_indices[i] =
          static_cast<uint32_t>(bit_idx >> WORD_SHIFT) & (0U - valid);
        in_range[i] = valid;
      }
      VisitPrefetched(
        batch_count, true, [&](idx_t i) { return words + word_indices[i]; },
        [&](idx_t i) {
          result[found_count] = UnsafeNumericCast<sel_t>(offset + i);
          found_count +=
            (words[word_indices[i]] >> bit_offsets[i]) & in_range[i];
        });
    }
    return found_count;
  }

  FilterPropagateResult LookupRange(U lower_bound, U upper_bound) const {
    const U lb_y = lower_bound - min;
    const U lb_bit_idx = lb_y >> shift;
    const auto lb_word_idx = lb_bit_idx >> WORD_SHIFT;

    const U ub_y = upper_bound - min;
    const U ub_bit_idx = ub_y >> shift;
    const auto ub_word_idx = ub_bit_idx >> WORD_SHIFT;

    const idx_t lb_bit_off =
      UnsafeNumericCast<idx_t>(lb_bit_idx & UnsafeNumericCast<U>(WORD_MASK));
    const idx_t ub_bit_off =
      UnsafeNumericCast<idx_t>(ub_bit_idx & UnsafeNumericCast<U>(WORD_MASK));

    // TODO: Count the amount of 1's in the range, compare to a threshold, and
    // make a decision if we want to use the per-row filter for this row group.
    if (lb_word_idx == ub_word_idx) {
      const auto range_mask =
        ((~0ULL << lb_bit_off) & (~0ULL >> (WORD_MASK - ub_bit_off)));
      if (bitmap[lb_word_idx] & range_mask) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }

    const auto lb_word_mask = (~0ULL << lb_bit_off);
    if (bitmap[lb_word_idx] & lb_word_mask) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }

    for (idx_t i = UnsafeNumericCast<idx_t>(lb_word_idx) + 1;
         i < UnsafeNumericCast<idx_t>(ub_word_idx); i++) {
      if (bitmap[i]) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
    }

    const auto ub_word_mask = ~0ULL >> (WORD_MASK - ub_bit_off);
    if (bitmap[ub_word_idx] & ub_word_mask) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }

    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }

  bool IsInitialized() const { return initialized; }

  bool IsDense() const { return dense; }

  U Min() const { return min; }

  U Span() const { return span; }

 private:
  static constexpr idx_t WORD_SHIFT = 6;
  static constexpr idx_t WORD_MASK = 63;

  bool initialized = false;
  //! All buckets within span are set, excluding padding bits in the final word.
  bool dense = false;
  U min;
  U span;
  idx_t shift;
  idx_t word_count;
  AllocatedData buf_;
  uint64_t* bitmap;
};

template<typename T>
struct NumericConverter {
  using comparable_type = typename MakeUnsigned<T>::type;

  static inline comparable_type Convert(T value) {
    // Overflow is explicitly allowed for unsigned to signed cast
    return static_cast<comparable_type>(value);
  }
};

struct StringPrefixConverter {
  static inline uint32_t Convert(const string_t& value) {
    return value.GetPrefixIntegerComparable();
  }
};

uint32_t StringMinComparable(const string_t& min_string) {
  return StringPrefixConverter::Convert(min_string);
}

uint32_t StringMaxComparable(const string_t& max_string) {
  if (max_string.GetSize() >= string_t::PREFIX_BYTES) {
    return max_string.GetPrefixIntegerComparable();
  }

  // Pad string prefix with 0xFF to keep correctness if max is truncated at \0
  // char, e.g., ab\0c -> ab
  std::array<char, string_t::PREFIX_BYTES> padded_prefix;
  padded_prefix.fill(char(0xFF));
  for (idx_t i = 0; i < max_string.GetSize(); i++) {
    padded_prefix[i] = max_string.GetData()[i];
  }
  return string_t(padded_prefix.data(), string_t::PREFIX_BYTES)
    .GetPrefixIntegerComparable();
}

template<typename T>
class NumericPrefixRangeFilter : public PrefixRangeFilter {
 private:
  using Comparable = typename MakeUnsigned<T>::type;

 public:
  void Initialize(ClientContext& context, idx_t number_of_rows, Value min_val,
                  Value max_val, idx_t max_bits) override {
    D_ASSERT(!IsPublished());
    D_ASSERT(min_val <= max_val);
    D_ASSERT(number_of_rows > 0);
    const auto min = NumericConverter<T>::Convert(min_val.GetValueUnsafe<T>());
    const auto max = NumericConverter<T>::Convert(max_val.GetValueUnsafe<T>());
    bitmap.Initialize(context, min, max - min, max_bits);
  }

  std::unique_ptr<BuildState> InitializeBuildState(
    ClientContext& context) const override {
    return bitmap.InitializeBuildState(context);
  }

  void InsertKeys(Vector& keys, BuildState& state) const override {
    D_ASSERT(!IsPublished());
    auto& bitmap_state = downCast<PrefixRangeBitmapBuildState>(state);
    bitmap.template InsertKeys<T, NumericConverter<T>, false>(
      keys, bitmap_state.bitmap);
  }

  void InsertKeysParallel(Vector& keys, BuildState& state) const override {
    D_ASSERT(!IsPublished());
    auto& bitmap_state = downCast<PrefixRangeBitmapBuildState>(state);
    bitmap.template InsertKeys<T, NumericConverter<T>, true>(
      keys, bitmap_state.bitmap);
  }

  void MergeBuildState(std::unique_ptr<BuildState> state) override {
    D_ASSERT(!IsPublished());
    bitmap.MergeBuildState(downCast<PrefixRangeBitmapBuildState>(*state));
  }

  idx_t GetBuildStateSize() const override {
    return bitmap.GetBuildStateSize();
  }

  idx_t LookupKeys(Vector& keys, optional_ptr<const SelectionVector> sel,
                   SelectionVector& result_sel, idx_t count) const override {
    if (keys.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      return bitmap.template LookupOne<T, NumericConverter<T>>(keys.GetValue(0))
               ? count
               : 0;
    }
    return bitmap.template LookupKeys<T, NumericConverter<T>>(
      keys, sel, result_sel, count);
  }

  FilterPropagateResult LookupRange(
    const BaseStatistics& stats) const override {
    const auto lb = NumericStats::GetMinUnsafe<T>(stats);
    const auto ub = NumericStats::GetMaxUnsafe<T>(stats);

    const auto bitmap_min = static_cast<T>(bitmap.Min());
    const auto bitmap_max = static_cast<T>(bitmap.Min() + bitmap.Span());
    if (ub < bitmap_min || lb > bitmap_max) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }
    if (bitmap.IsDense() && lb >= bitmap_min && ub <= bitmap_max) {
      return FilterPropagateResult::FILTER_ALWAYS_TRUE;
    }

    const auto adjusted_lb =
      NumericConverter<T>::Convert(std::max<T>(lb, bitmap_min));
    const auto adjusted_ub =
      NumericConverter<T>::Convert(std::min<T>(ub, bitmap_max));
    return bitmap.LookupRange(adjusted_lb, adjusted_ub);
  }

  bool IsInitialized() const override { return bitmap.IsInitialized(); }

 private:
  PrefixRangeBitmap<Comparable> bitmap;
};

class StringPrefixRangeFilter : public PrefixRangeFilter {
 public:
  void Initialize(ClientContext& context, idx_t number_of_rows, Value min_val,
                  Value max_val, idx_t max_bits) override {
    D_ASSERT(!IsPublished());
    D_ASSERT(min_val <= max_val);
    D_ASSERT(number_of_rows > 0);
    const auto min =
      StringPrefixConverter::Convert(min_val.GetValueUnsafe<string_t>());
    const auto max =
      StringPrefixConverter::Convert(max_val.GetValueUnsafe<string_t>());
    D_ASSERT(min <= max);
    bitmap.Initialize(context, min, max - min, max_bits);
  }

  std::unique_ptr<BuildState> InitializeBuildState(
    ClientContext& context) const override {
    return bitmap.InitializeBuildState(context);
  }

  void InsertKeys(Vector& keys, BuildState& state) const override {
    D_ASSERT(!IsPublished());
    auto& bitmap_state = downCast<PrefixRangeBitmapBuildState>(state);
    bitmap.template InsertKeys<string_t, StringPrefixConverter, false>(
      keys, bitmap_state.bitmap);
  }

  void InsertKeysParallel(Vector& keys, BuildState& state) const override {
    D_ASSERT(!IsPublished());
    auto& bitmap_state = downCast<PrefixRangeBitmapBuildState>(state);
    bitmap.template InsertKeys<string_t, StringPrefixConverter, true>(
      keys, bitmap_state.bitmap);
  }

  void MergeBuildState(std::unique_ptr<BuildState> state) override {
    D_ASSERT(!IsPublished());
    bitmap.MergeBuildState(downCast<PrefixRangeBitmapBuildState>(*state));
  }

  idx_t GetBuildStateSize() const override {
    return bitmap.GetBuildStateSize();
  }

  idx_t LookupKeys(Vector& keys, optional_ptr<const SelectionVector> sel,
                   SelectionVector& result_sel, idx_t count) const override {
    if (keys.GetVectorType() == VectorType::CONSTANT_VECTOR) {
      return bitmap.template LookupOne<string_t, StringPrefixConverter>(
               keys.GetValue(0))
               ? count
               : 0;
    }
    return bitmap.template LookupKeys<string_t, StringPrefixConverter>(
      keys, sel, result_sel, count);
  }

  FilterPropagateResult LookupRange(
    const BaseStatistics& stats) const override {
    auto lower_bound_comparable = StringMinComparable(StringStats::Min(stats));
    auto upper_bound_comparable = StringMaxComparable(StringStats::Max(stats));
    if (lower_bound_comparable > upper_bound_comparable) {
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
    }

    const auto bitmap_min = bitmap.Min();
    const auto bitmap_max = bitmap.Min() + bitmap.Span();
    if (upper_bound_comparable < bitmap_min ||
        lower_bound_comparable > bitmap_max) {
      return FilterPropagateResult::FILTER_ALWAYS_FALSE;
    }

    lower_bound_comparable =
      std::max<uint32_t>(lower_bound_comparable, bitmap_min);
    upper_bound_comparable =
      std::min<uint32_t>(upper_bound_comparable, bitmap_max);
    return bitmap.LookupRange(lower_bound_comparable, upper_bound_comparable);
  }

  bool IsInitialized() const override { return bitmap.IsInitialized(); }

 private:
  PrefixRangeBitmap<uint32_t> bitmap;
};

template<typename T>
bool ComputeSpan(const Value& lower_bound, const Value& upper_bound,
                 uhugeint_t& result) {
  T lb_value = lower_bound.GetValueUnsafe<T>();
  T ub_value = upper_bound.GetValueUnsafe<T>();
  T res;
  if (TrySubtractOperator::Operation(ub_value, lb_value, res)) {
    result = Uhugeint::Convert(res);
    return true;
  } else {
    return false;
  }
}

bool ComputeStringPrefixSpan(const Value& lower_bound, const Value& upper_bound,
                             uhugeint_t& result) {
  auto lb_value =
    lower_bound.GetValueUnsafe<string_t>().GetPrefixIntegerComparable();
  auto ub_value =
    upper_bound.GetValueUnsafe<string_t>().GetPrefixIntegerComparable();
  uint32_t res;
  if (TrySubtractOperator::Operation(ub_value, lb_value, res)) {
    result = Uhugeint::Convert(res);
    return true;
  } else {
    return false;
  }
}

std::unique_ptr<PrefixRangeFilter> PrefixRangeFilter::CreatePrefixRangeFilter(
  const LogicalType& key_type) {
  switch (key_type.InternalType()) {
    case PhysicalType::UINT8:
      return std::make_unique<NumericPrefixRangeFilter<uint8_t>>();
    case PhysicalType::UINT16:
      return std::make_unique<NumericPrefixRangeFilter<uint16_t>>();
    case PhysicalType::UINT32:
      return std::make_unique<NumericPrefixRangeFilter<uint32_t>>();
    case PhysicalType::UINT64:
      return std::make_unique<NumericPrefixRangeFilter<uint64_t>>();
    case PhysicalType::INT8:
      return std::make_unique<NumericPrefixRangeFilter<int8_t>>();
    case PhysicalType::INT16:
      return std::make_unique<NumericPrefixRangeFilter<int16_t>>();
    case PhysicalType::INT32:
      return std::make_unique<NumericPrefixRangeFilter<int32_t>>();
    case PhysicalType::INT64:
      return std::make_unique<NumericPrefixRangeFilter<int64_t>>();
    case PhysicalType::VARCHAR:
      return std::make_unique<StringPrefixRangeFilter>();
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    default:
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
        ERR_MSG("Prefix range filter is not implemented for type ",
                key_type.ToString()));
  }
}

bool PrefixRangeFilter::TryComputeSpan(const Value& lower_bound,
                                       const Value& upper_bound,
                                       uhugeint_t& result) {
  if (lower_bound.type().InternalType() != upper_bound.type().InternalType()) {
    return false;
  }

  switch (lower_bound.type().InternalType()) {
    case PhysicalType::UINT8:
      return ComputeSpan<uint8_t>(lower_bound, upper_bound, result);
    case PhysicalType::UINT16:
      return ComputeSpan<uint16_t>(lower_bound, upper_bound, result);
    case PhysicalType::UINT32:
      return ComputeSpan<uint32_t>(lower_bound, upper_bound, result);
    case PhysicalType::UINT64:
      return ComputeSpan<uint64_t>(lower_bound, upper_bound, result);
    case PhysicalType::INT8:
      return ComputeSpan<int8_t>(lower_bound, upper_bound, result);
    case PhysicalType::INT16:
      return ComputeSpan<int16_t>(lower_bound, upper_bound, result);
    case PhysicalType::INT32:
      return ComputeSpan<int32_t>(lower_bound, upper_bound, result);
    case PhysicalType::INT64:
      return ComputeSpan<int64_t>(lower_bound, upper_bound, result);
    case PhysicalType::VARCHAR:
      return ComputeStringPrefixSpan(lower_bound, upper_bound, result);
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    default:
      return false;
  }
}

bool PrefixRangeFilter::SupportedType(const LogicalType& type) {
  switch (type.InternalType()) {
    case PhysicalType::UINT8:
    case PhysicalType::UINT16:
    case PhysicalType::UINT32:
    case PhysicalType::UINT64:
    case PhysicalType::INT8:
    case PhysicalType::INT16:
    case PhysicalType::INT32:
    case PhysicalType::INT64:
    case PhysicalType::VARCHAR:
      return true;
    case PhysicalType::INT128:
    case PhysicalType::UINT128:
    default:
      return false;
  }
}

PrefixRangeFunctionData::PrefixRangeFunctionData(
  optional_ptr<PrefixRangeFilter> filter_p, bool filters_null_values_p,
  const std::string& key_column_name_p, const LogicalType& key_type_p,
  float selectivity_threshold_p, idx_t n_vectors_to_check_p)
  : filter(filter_p),
    filters_null_values(filters_null_values_p),
    selectivity_threshold(selectivity_threshold_p),
    key_column_name(key_column_name_p),
    key_type(key_type_p),
    n_vectors_to_check(n_vectors_to_check_p) {}

std::unique_ptr<FunctionData> PrefixRangeFunctionData::Copy() const {
  return std::make_unique<PrefixRangeFunctionData>(
    filter, filters_null_values, key_column_name, key_type,
    selectivity_threshold, n_vectors_to_check);
}

bool PrefixRangeFunctionData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<PrefixRangeFunctionData>(other_p);
  return filter.get() == other.filter.get() &&
         filters_null_values == other.filters_null_values &&
         key_column_name == other.key_column_name && key_type == other.key_type;
}

struct PrefixRangeLocalState : public SelectivityTrackingLocalState {
  using SelectivityTrackingLocalState::SelectivityTrackingLocalState;

  SelectionVector filter_sel;
  SelectionVector result_sel;
};

static idx_t SelectPrefixRange(Vector& input,
                               const PrefixRangeFunctionData& func_data,
                               SelectionVector& filter_sel,
                               SelectionVector& result_sel, idx_t count) {
  D_ASSERT(func_data.filter);
  const auto filter_count =
    func_data.filter->LookupKeys(input, nullptr, result_sel, count);
  if (func_data.filters_null_values || filter_count == count) {
    return filter_count;
  }

  UnifiedVectorFormat input_data;
  input.ToUnifiedFormat(input_data);
  if (input_data.validity.CannotHaveNull()) {
    return filter_count;
  }

  if (filter_sel.Capacity() < count) {
    filter_sel.Initialize(count);
  }
  std::copy_n(result_sel.data(), filter_count, filter_sel.data());
  idx_t result_count = 0;
  idx_t filter_idx = 0;
  for (idx_t i = 0; i < count; i++) {
    const auto matched =
      filter_idx < filter_count && filter_sel.get_index_unsafe(filter_idx) == i;
    filter_idx += matched;
    const auto input_idx = input_data.sel->get_index(i);
    if (matched || !input_data.validity.RowIsValid(input_idx)) {
      result_sel.set_index(result_count++, i);
    }
  }
  return result_count;
}

static std::unique_ptr<FunctionLocalState> PrefixRangeInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  auto& data = downCast<PrefixRangeFunctionData>(*bind_data);
  if (!data.filter) {
    return nullptr;
  }
  return std::make_unique<PrefixRangeLocalState>(data.n_vectors_to_check,
                                                 data.selectivity_threshold);
}

static idx_t PrefixRangeSelect(DataChunk& args, ExpressionState& state,
                               optional_ptr<const SelectionVector> sel,
                               optional_ptr<SelectionVector> true_sel,
                               optional_ptr<SelectionVector> false_sel) {
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& func_data = downCast<PrefixRangeFunctionData>(*func_expr.BindInfo());
  auto count = args.size();
  if (!func_data.filter || !func_data.filter->IsInitialized()) {
    return SetAllTrueSelection(count, sel, true_sel, false_sel);
  }
  auto local_state_ptr = ExecuteFunctionState::GetFunctionState(state);
  D_ASSERT(local_state_ptr);
  auto& local_state = downCast<PrefixRangeLocalState>(*local_state_ptr);
  if (func_data.n_vectors_to_check != 0 && !local_state.IsActive()) {
    local_state.Update(0, 0);
    return SetAllTrueSelection(count, sel, true_sel, false_sel);
  }

  auto& result_true_sel =
    GetFilterResultSelection(count, sel, true_sel, local_state.result_sel);
  auto approved_count = SelectPrefixRange(
    args.data[0], func_data, local_state.filter_sel, result_true_sel, count);
  approved_count = TranslateSelection(count, sel, result_true_sel,
                                      approved_count, true_sel, false_sel);
  if (func_data.n_vectors_to_check != 0) {
    local_state.Update(approved_count, count);
  }
  return approved_count;
}

ScalarFunction PrefixRangeScalarFun::GetFunction(
  const LogicalType& input_type) {
  ScalarFunction func(NAME, {input_type}, LogicalType::BOOLEAN, nullptr,
                      TableFilterFunctions::Bind);
  func.GetSignature().GetParameter(0).SetName("col");
  func.SetInitStateCallback(PrefixRangeInitLocalState);
  func.SetSelectCallback(PrefixRangeSelect);
  func.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  func.SetFilterPruneCallback(PrefixRangeScalarFun::FilterPrune);
  func.SetSerializeCallback(TableFilterFunctionSerialize);
  func.SetToStringCallback(TableFilterFunctionToString);
  return func;
}

std::string PrefixRangeScalarFun::ToString(std::string_view column_name,
                                           std::string_view key_column_name) {
  return absl::StrCat(column_name, " IN PRF(", key_column_name, ")");
}

FilterPropagateResult PrefixRangeScalarFun::FilterPrune(
  const FunctionStatisticsPruneInput& input) {
  if (!input.bind_data) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& data = downCast<PrefixRangeFunctionData>(*input.bind_data);
  if (!data.filter || !data.filter->IsInitialized()) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  if (!data.filters_null_values) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto column_stats = input.ChildStats(0);
  if (!column_stats) {
    return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
  auto& stats = *column_stats;
  if (!stats.CanHaveNoNull()) {
    return FilterPropagateResult::FILTER_ALWAYS_FALSE;
  }
  switch (stats.GetStatsType()) {
    case StatisticsType::NUMERIC_STATS: {
      if (!NumericStats::HasMinMax(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      const auto result = data.filter->LookupRange(stats);
      if (result == FilterPropagateResult::FILTER_ALWAYS_TRUE &&
          stats.CanHaveNull()) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      return result;
    }
    case StatisticsType::STRING_STATS: {
      if (!StringStats::HasMinMax(stats)) {
        return FilterPropagateResult::NO_PRUNING_POSSIBLE;
      }
      return data.filter->LookupRange(stats);
    }
    default:
      return FilterPropagateResult::NO_PRUNING_POSSIBLE;
  }
}

ScalarFunction TableFilterPrefixRangeFun::GetFunction() {
  return PrefixRangeScalarFun::GetFunction(LogicalType::ANY);
}

}  // namespace duckdb
