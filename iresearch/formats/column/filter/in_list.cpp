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

#include <algorithm>
#include <bit>
#include <string>
#include <type_traits>
#include <vector>

#include "iresearch/formats/column/filter/compare_values.hpp"
#include "iresearch/formats/column/filter/filters.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/types/physical_type_axis.hpp"
#include "iresearch/vector/dictionary.hpp"
#include "iresearch/vector/flat.hpp"

namespace duckdb {
namespace {

template<typename T>
class InFilterExecutor final : public FilterExecutor {
 public:
  explicit InFilterExecutor(std::vector<Value> literals_p)
    : literals(std::move(literals_p)) {
    constants.reserve(literals.size());
    for (const auto& literal : literals) {
      constants.push_back(literal.GetValueUnsafe<T>());
    }
  }

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    (void)scan_count;
    if (approved_tuple_count == 0) {
      return 0;
    }
    PrepareCapacity(approved_tuple_count);
    const auto before_count = approved_tuple_count;
    if (!sel.IsSet() && vector.GetVectorType() == VectorType::FLAT_VECTOR &&
        approved_tuple_count <= STANDARD_VECTOR_SIZE) {
      uint64_t mask[MASK_WORDS];
      std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
      MaskFlat(vector, approved_tuple_count, mask);
      approved_tuple_count =
        MaskToSelection(mask, approved_tuple_count, result_sel);
    } else if (vector.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
               PrepareVerdicts(vector, approved_tuple_count)) {
      auto& current_sel =
        sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
      approved_tuple_count = SelectByVerdicts(
        DictionaryVector::SelVector(vector), current_sel, approved_tuple_count);
    } else {
      UnifiedVectorFormat vdata;
      vector.ToUnifiedFormat(vdata);
      auto& current_sel =
        sel.IsSet() ? sel : *FlatVector::IncrementalSelectionVector();
      approved_tuple_count =
        vdata.validity.CannotHaveNull()
          ? Select<false>(vdata, current_sel, approved_tuple_count)
          : Select<true>(vdata, current_sel, approved_tuple_count);
    }
    if (approved_tuple_count != before_count) {
      sel.Initialize(result_sel);
    }
    return approved_tuple_count;
  }

  bool CanCache() const final { return true; }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final {
    return CreateBooleanCache(values, count);
  }

  bool FiltersMasks() const final { return !std::is_same_v<T, string_t>; }

  void FilterMask(Vector& vector, idx_t count, uint64_t* mask) final {
    D_ASSERT(vector.GetVectorType() == VectorType::FLAT_VECTOR &&
             FiltersMasks());
    MaskFlat(vector, count, mask);
  }

  bool FindEntries(TextLookup& lookup,
                   irs::codecs::text::EntryRanges& out) final {
    if constexpr (!std::is_same_v<T, string_t>) {
      return false;
    } else {
      const uint64_t size = lookup.lookup_size;
      if (!lookup.sorted ||
          (!literals.empty() &&
           literals.front().type().id() != LogicalTypeId::VARCHAR) ||
          literals.size() * PROBE_COST * std::bit_width(size) > size) {
        return false;
      }
      irs::codecs::text::EntryRanges ranges;
      ranges.reserve(literals.size());
      for (const auto& literal : literals) {
        const std::string_view key = StringValue::Get(literal);
        ranges.emplace_back(lookup.Lower(key), lookup.Upper(key));
      }
      out = Normalize(std::move(ranges));
      return true;
    }
  }

  bool FiltersValues() const final { return true; }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    return valid && Contains(Load<T>(value));
  }

 private:
  bool Contains(const T& value) const {
    bool match = false;
    for (const auto& constant : constants) {
      match |= InlineComparison::CompareInline<T, Equals>(value, constant);
    }
    return match;
  }

  void MaskFlat(const Vector& vector, idx_t count, uint64_t* mask) const {
    using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
    const auto data = FlatVector::GetData<STORED>(vector);
    const auto validity = FlatVector::Validity(vector).GetData();
    for (idx_t first = 0; first < count; first += 64) {
      const auto rows = std::min<idx_t>(64, count - first);
      const auto in_rows =
        rows == 64 ? ~uint64_t(0) : (uint64_t(1) << rows) - 1;
      const auto valid = validity ? validity[first / 64] & in_rows : in_rows;
      const auto dense =
        rows == 64 &&
        (InlineComparison::COMPARES_ANY_BITS<T> || valid == in_rows);
      uint64_t bits = 0;
      if (dense) {
        for (const auto& constant : constants) {
          for (idx_t j = 0; j < 64; j++) {
            bits |= uint64_t(InlineComparison::CompareInline<T, Equals>(
                      static_cast<T>(data[first + j]), constant))
                    << j;
          }
        }
        bits &= valid;
      } else {
        for (auto rest = valid; rest != 0; rest &= rest - 1) {
          const auto j = std::countr_zero(rest);
          bits |= uint64_t(Contains(static_cast<T>(data[first + j]))) << j;
        }
      }
      mask[first / 64] &= bits;
    }
  }

  template<bool CAN_HAVE_NULL>
  idx_t Select(const UnifiedVectorFormat& vdata, const SelectionVector& sel,
               idx_t approved_tuple_count) {
    const auto data = UnifiedVectorFormat::GetData<T>(vdata);
    idx_t result_count = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      const auto idx = sel.get_index(i);
      const auto vector_idx = vdata.sel->get_index(idx);
      result_sel.set_index(result_count, idx);
      result_count +=
        (!CAN_HAVE_NULL || vdata.validity.RowIsValid(vector_idx)) &&
        Contains(data[vector_idx]);
    }
    return result_count;
  }

  bool PrepareVerdicts(const Vector& vector, idx_t approved_tuple_count) {
    const auto entries = DictionaryVector::DictionarySize(vector);
    const auto& id = DictionaryVector::DictionaryId(vector);
    if (!entries.IsValid() || id.empty()) {
      return false;
    }
    if (id == verdicts_id) {
      return true;
    }
    const auto count = entries.GetIndex();
    if (count > MAX_VERDICT_ENTRIES ||
        (count > STANDARD_VECTOR_SIZE &&
         approved_tuple_count * 2 <= STANDARD_VECTOR_SIZE)) {
      return false;
    }
    auto& dictionary = DictionaryVector::Child(vector);
    D_ASSERT(dictionary.GetVectorType() == VectorType::FLAT_VECTOR);
    using STORED = std::conditional_t<std::is_same_v<T, bool>, uint8_t, T>;
    const auto data = FlatVector::GetData<STORED>(dictionary);
    const auto& validity = FlatVector::Validity(dictionary);
    verdicts.resize(count);
    for (idx_t entry = 0; entry < count; entry++) {
      verdicts[entry] =
        validity.RowIsValid(entry) && Contains(static_cast<T>(data[entry]));
    }
    verdicts_id = id;
    return true;
  }

  idx_t SelectByVerdicts(const SelectionVector& dictionary_sel,
                         const SelectionVector& sel,
                         idx_t approved_tuple_count) {
    const auto accepted = verdicts.data();
    idx_t result_count = 0;
    for (idx_t i = 0; i < approved_tuple_count; i++) {
      const auto idx = sel.get_index(i);
      result_sel.set_index(result_count, idx);
      result_count += accepted[dictionary_sel.get_index(idx)];
    }
    return result_count;
  }

  void PrepareCapacity(idx_t count) {
    if (current_capacity >= count) {
      return;
    }
    current_capacity = AlignValue<idx_t, 8>(count);
    result_sel.Initialize(current_capacity);
  }

  static constexpr idx_t MAX_VERDICT_ENTRIES = 200000;
  static constexpr uint64_t PROBE_COST = 8;

  std::vector<Value> literals;
  std::vector<T> constants;
  SelectionVector result_sel;
  idx_t current_capacity = 0;
  std::string verdicts_id;
  std::vector<uint8_t> verdicts;
};

}  // namespace

std::unique_ptr<FilterExecutor> MakeInFilter(PhysicalType type,
                                             std::vector<Value> literals) {
  return irs::Resolve<PrimitiveTypes>(
    type, [&]<typename T> -> std::unique_ptr<FilterExecutor> {
      return std::make_unique<InFilterExecutor<T>>(std::move(literals));
    });
}

}  // namespace duckdb
