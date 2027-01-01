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

#include <absl/algorithm/container.h>

#include <algorithm>
#include <string>
#include <vector>

#include "iresearch/formats/column/filter/adaptive_filter.hpp"
#include "iresearch/formats/column/filter/filters.hpp"
#include "iresearch/formats/column/filter/masks.hpp"
#include "iresearch/utils/bits/words.hpp"
#include "iresearch/utils/string/util.hpp"
#include "iresearch/vector/flat.hpp"

namespace duckdb {
namespace {

class ConjunctionAndFilterExecutor final : public FilterExecutor {
 public:
  ConjunctionAndFilterExecutor(
    std::vector<std::unique_ptr<FilterExecutor>> children_p, FilterOrder order)
    : children(std::move(children_p)),
      adaptive_filter(std::move(order)),
      filters_values(AllChildrenFilterValues(children)),
      filters_masks(AllChildrenFilterMasks(children)) {}

  bool CanCache() const final {
    for (const auto& child : children) {
      if (!child->CanCache()) {
        return false;
      }
    }
    return true;
  }
  std::unique_ptr<TableFilterCache> CreateCache(Vector& values,
                                                idx_t count) final;

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    const auto state = adaptive_filter.BeginFilter();
    const auto& permutation = adaptive_filter.GetPermutation();
    idx_t child = 0;
    if (filters_masks && !sel.IsSet() &&
        vector.GetVectorType() == VectorType::FLAT_VECTOR &&
        approved_tuple_count <= STANDARD_VECTOR_SIZE) {
      uint64_t mask[MASK_WORDS];
      std::fill_n(mask, (approved_tuple_count + 63) / 64, ~uint64_t(0));
      auto rows = approved_tuple_count;
      for (; child < children.size() &&
             rows * MASKED_SHARE >= approved_tuple_count;
           child++) {
        children[permutation[child]]->FilterMask(vector, approved_tuple_count,
                                                 mask);
        rows =
          irs::CountBits(mask, ValidityMask::EntryCount(approved_tuple_count));
      }
      if (rows != approved_tuple_count) {
        if (!result_sel.IsSet()) {
          result_sel.Initialize(STANDARD_VECTOR_SIZE);
        }
        result_sel.SelectMask(mask, approved_tuple_count);
        sel.Initialize(result_sel);
        approved_tuple_count = rows;
      }
    }
    for (; child < children.size() && approved_tuple_count != 0; child++) {
      children[permutation[child]]->FilterSelection(sel, vector, scan_count,
                                                    approved_tuple_count);
    }
    adaptive_filter.EndFilter(state);
    return approved_tuple_count;
  }

  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final {
    irs::EntryRanges ranges;
    for (idx_t i = 0; i < children.size(); i++) {
      if (!children[i]->FindEntries(lookup, i == 0 ? out : ranges)) {
        return false;
      }
      if (i != 0) {
        out = Intersect(out, ranges);
      }
    }
    return true;
  }

  bool FindNeedles(TextNeedles& out) final {
    if (const auto* const prefix = PrefixOf(children)) {
      out = {
        .texts = {StringValue::Get(*prefix)}, .prefix = true, .decides = true};
      return true;
    }
    for (auto& child : children) {
      TextNeedles found;
      if (!child->FindNeedles(found) || found.negated) {
        continue;
      }
      if (found.prefix) {
        out = std::move(found);
        out.decides = false;
        return true;
      }
      out.texts.append_range(found.texts);
    }
    return !out.texts.empty();
  }

  bool FindComparisons(TakeComparison take) final {
    return absl::c_all_of(children, [&](const auto& child) {
      return child->FindComparisons(take);
    });
  }

  bool ComparisonsStay() const final {
    return absl::c_all_of(
      children, [](const auto& child) { return child->ComparisonsStay(); });
  }

  bool FiltersMasks() const final { return filters_masks; }

  void FilterMask(Vector& vector, idx_t count, uint64_t* mask) final {
    for (auto& child : children) {
      child->FilterMask(vector, count, mask);
    }
  }

  bool FiltersValues() const final { return filters_values; }

  bool FilterValue(const_data_ptr_t value, bool valid) final {
    for (auto& child : children) {
      if (!child->FilterValue(value, valid)) {
        return false;
      }
    }
    return true;
  }

 private:
  static constexpr idx_t MASKED_SHARE = 4;

  static const Value* PrefixOf(
    const std::vector<std::unique_ptr<FilterExecutor>>& children) {
    const Value* from = nullptr;
    const Value* below = nullptr;
    bool others = false;
    const auto take = [&](ExpressionType type, const Value& constant) {
      const bool text = !constant.IsNull() && constant.type().InternalType() ==
                                                PhysicalType::VARCHAR;
      if (text && type == ExpressionType::COMPARE_GREATERTHANOREQUALTO &&
          !from) {
        from = &constant;
      } else if (text && type == ExpressionType::COMPARE_LESSTHAN && !below) {
        below = &constant;
      } else {
        others = true;
      }
    };
    const bool compares = absl::c_all_of(children, [&](const auto& child) {
      return child->FindComparisons(take);
    });
    if (!compares || others || !from || !below) {
      return nullptr;
    }
    std::string next = StringValue::Get(*from);
    return StringUtil::FindNextPrefix(next) && next == StringValue::Get(*below)
             ? from
             : nullptr;
  }

  static bool AllChildrenFilterValues(
    const std::vector<std::unique_ptr<FilterExecutor>>& children) {
    return absl::c_all_of(
      children, [](const auto& child) { return child->FiltersValues(); });
  }
  static bool AllChildrenFilterMasks(
    const std::vector<std::unique_ptr<FilterExecutor>>& children) {
    return absl::c_all_of(
      children, [](const auto& child) { return child->FiltersMasks(); });
  }

  std::vector<std::unique_ptr<FilterExecutor>> children;
  AdaptiveFilter adaptive_filter;
  SelectionVector result_sel;
  bool filters_values;
  bool filters_masks;
};

class ConjunctionOrFilterExecutor final : public FilterExecutor {
 public:
  explicit ConjunctionOrFilterExecutor(
    std::vector<std::unique_ptr<FilterExecutor>> children_p)
    : children(std::move(children_p)) {}

  idx_t FilterSelection(SelectionVector& sel, Vector& vector, idx_t scan_count,
                        idx_t& approved_tuple_count) final {
    if (approved_tuple_count == 0) {
      return 0;
    }
    const auto capacity =
      std::max<idx_t>(approved_tuple_count, STANDARD_VECTOR_SIZE);
    if (result_sel.Capacity() < approved_tuple_count) {
      result_sel.Initialize(capacity);
      merge_sel.Initialize(capacity);
    }
    const auto has_selection = sel.IsSet();
    if (has_selection) {
      if (input_sel.Capacity() < approved_tuple_count) {
        input_sel.Initialize(capacity);
        child_input.Initialize(capacity);
      }
      std::copy_n(sel.data(), approved_tuple_count, input_sel.data());
    }
    idx_t result_count = 0;
    for (auto& child : children) {
      SelectionVector child_sel;
      if (has_selection) {
        std::copy_n(input_sel.data(), approved_tuple_count, child_input.data());
        child_sel.Initialize(child_input);
      }
      auto child_count = approved_tuple_count;
      child->FilterSelection(child_sel, vector, scan_count, child_count);
      if (child_count == approved_tuple_count) {
        if (has_selection) {
          sel.Initialize(input_sel);
        }
        return approved_tuple_count;
      }
      // Scan filters preserve ordered selections; merge without repeating
      // overlapping matches.
      idx_t left = 0;
      idx_t right = 0;
      idx_t merged_count = 0;
      while (left < result_count || right < child_count) {
        auto left_index =
          left < result_count ? result_sel.get_index(left) : scan_count;
        auto right_index =
          right < child_count ? child_sel.get_index(right) : scan_count;
        auto index = std::min(left_index, right_index);
        merge_sel.set_index(merged_count++, index);
        left += left_index == index;
        right += right_index == index;
      }
      std::swap(result_sel, merge_sel);
      result_count = merged_count;
    }
    sel.Initialize(result_sel);
    approved_tuple_count = result_count;
    return result_count;
  }

  bool FindEntries(TextLookup& lookup, irs::EntryRanges& out) final {
    irs::EntryRanges ranges;
    for (idx_t i = 0; i < children.size(); i++) {
      if (!children[i]->FindEntries(lookup, i == 0 ? out : ranges)) {
        return false;
      }
      if (i != 0) {
        out.append_range(ranges);
      }
    }
    out = Normalize(std::move(out));
    return true;
  }

 private:
  std::vector<std::unique_ptr<FilterExecutor>> children;
  SelectionVector input_sel;
  SelectionVector child_input;
  SelectionVector result_sel;
  SelectionVector merge_sel;
};

class ConjunctionFilterCache final : public TableFilterCache {
 public:
  ConjunctionFilterCache(
    std::vector<std::unique_ptr<TableFilterCache>> children_p,
    AdaptiveFilter& adaptive_filter_p)
    : children(std::move(children_p)), adaptive_filter(adaptive_filter_p) {}

  bool CanAcceptAll() const final {
    return absl::c_all_of(
      children, [](const auto& child) { return child->CanAcceptAll(); });
  }

  void Filter(const SelectionVector& values, SelectionVector& sel,
              idx_t& count) final {
    if (count == 0) {
      return;
    }
    const auto adapt = !CanAcceptAll();
    const auto state =
      adapt ? adaptive_filter.BeginFilter() : AdaptiveFilterState();
    for (auto child_idx : adaptive_filter.GetPermutation()) {
      children[child_idx]->Filter(values, sel, count);
      if (count == 0) {
        break;
      }
    }
    if (adapt) {
      adaptive_filter.EndFilter(state);
    }
  }

 private:
  std::vector<std::unique_ptr<TableFilterCache>> children;
  AdaptiveFilter& adaptive_filter;
};

std::unique_ptr<TableFilterCache> ConjunctionAndFilterExecutor::CreateCache(
  Vector& values, idx_t count) {
  std::vector<std::unique_ptr<TableFilterCache>> caches;
  caches.reserve(children.size());
  for (auto& child : children) {
    caches.push_back(child->CreateCache(values, count));
  }
  return std::make_unique<ConjunctionFilterCache>(std::move(caches),
                                                  adaptive_filter);
}

}  // namespace

std::unique_ptr<FilterExecutor> MakeAndFilter(
  std::vector<std::unique_ptr<FilterExecutor>> children, FilterOrder order) {
  return std::make_unique<ConjunctionAndFilterExecutor>(std::move(children),
                                                        std::move(order));
}

std::unique_ptr<FilterExecutor> MakeOrFilter(
  std::vector<std::unique_ptr<FilterExecutor>> children) {
  return std::make_unique<ConjunctionOrFilterExecutor>(std::move(children));
}

}  // namespace duckdb
