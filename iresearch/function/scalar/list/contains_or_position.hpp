////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// iresearch/LICENSE.duckdb
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <type_traits>

#include "iresearch/common/vector/constant_vector.hpp"
#include "iresearch/execution/expression_executor_state.hpp"
#include "iresearch/function/function.hpp"
#include "iresearch/function/scalar/list/list_elements.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/utils/down_cast.hpp"

namespace duckdb {

template<typename T>
class ListSearch : public FunctionLocalState {
 public:
  explicit ListSearch(bool keeps_list) : _keeps_list{keeps_list} {}

  template<typename RETURN_TYPE, bool FIND_NULLS>
  void Execute(const Vector& lists, const Vector& elements,
               const Vector& targets, Vector& result, idx_t count) {
    const ComparedValues<T> wanted{targets, count};
    if (lists.GetVectorType() != VectorType::CONSTANT_VECTOR ||
        ConstantVector::IsNull(lists)) {
      Elements own{lists, elements};
      Search<RETURN_TYPE, FIND_NULLS>(
        own, wanted, result, count, [&](const auto& list, const T& value) {
          return Find<RETURN_TYPE>(own, list, own.Of(list), value);
        });
      return;
    }
    std::optional<ConstantList> own;
    auto& constant = _keeps_list ? _constant : own;
    if (!constant) {
      constant.emplace(lists, elements);
    }
    if (constant->HasTable(count)) {
      Search<RETURN_TYPE, FIND_NULLS>(
        constant->elements, wanted, result, count,
        [&](const auto&, const T& value) { return constant->Find(value); });
      return;
    }
    Search<RETURN_TYPE, FIND_NULLS>(constant->elements, wanted, result, count,
                                    [&](const auto& list, const T& value) {
                                      return Find<RETURN_TYPE>(
                                        constant->elements, list,
                                        constant->values, value);
                                    });
  }

 private:
  using Elements = ListElements<T, true>;

  struct ConstantList {
    static constexpr size_t kFewConstants =
      std::is_integral_v<T> ? 192 / sizeof(T) : 8;
    static constexpr idx_t kRowsPerTable = 64;

    ConstantList(const Vector& lists, const Vector& source)
      : list{Vector::Ref(lists)},
        source{Vector::Ref(source)},
        elements{this->list, this->source},
        entry{*ConstantVector::GetData<list_entry_t>(this->list)},
        values{elements.Of(entry)} {}

    static idx_t LengthOf(const T& value) {
      if constexpr (std::is_same_v<T, string_t>) {
        return value.GetSize();
      } else {
        return 0;
      }
    }

    bool HasTable(idx_t rows) {
      searched_rows += rows;
      if (values.size() <= kFewConstants || searched_rows < kRowsPerTable) {
        return false;
      }
      if (positions.empty()) {
        positions.reserve(values.size());
        for (idx_t i = 0; i < values.size(); ++i) {
          positions.try_emplace(values[i], PositionOf(elements, entry, i));
          longest = std::max(longest, LengthOf(values[i]));
        }
      }
      return true;
    }

    idx_t Find(const T& value) const {
      if (LengthOf(value) > longest) {
        return DConstants::INVALID_INDEX;
      }
      const auto found = positions.find(value);
      return found == positions.end() ? DConstants::INVALID_INDEX
                                      : found->second;
    }

    Vector list;
    Vector source;
    Elements elements;
    list_entry_t entry;
    std::span<const T> values;
    ElementPositions<T> positions;
    idx_t longest = 0;
    idx_t searched_rows = 0;
  };

  static idx_t PositionOf(const Elements& elements, const list_entry_t& list,
                          idx_t position) {
    return elements.RowOf(list, position) - list.offset;
  }

  template<typename RETURN_TYPE>
  static idx_t Find(const Elements& elements, const list_entry_t& list,
                    std::span<const T> values, const T& value) {
    if constexpr (std::is_same_v<RETURN_TYPE, bool>) {
      return HasElement(values, value) ? 0 : DConstants::INVALID_INDEX;
    } else {
      const auto position = FindElement(values, value);
      return position == DConstants::INVALID_INDEX
               ? position
               : PositionOf(elements, list, position);
    }
  }

  template<typename RETURN_TYPE, bool FIND_NULLS, typename FindValue>
  static void Search(const Elements& elements, const ComparedValues<T>& wanted,
                     Vector& result, idx_t count, FindValue&& find) {
    UnifiedVectorFormat format;
    elements.Lists().ToUnifiedFormat(format);
    const auto* const lists =
      UnifiedVectorFormat::GetData<list_entry_t>(format);
    result.SetVectorType(VectorType::FLAT_VECTOR);
    FlatVector::SetSize(result, count_t(count));
    auto* const found = FlatVector::GetDataMutable<RETURN_TYPE>(result);
    auto& validity = FlatVector::ValidityMutable(result);
    const auto write = [&](idx_t row, idx_t position) {
      const bool is_found = position != DConstants::INVALID_INDEX;
      if constexpr (std::is_same_v<RETURN_TYPE, bool>) {
        found[row] = is_found;
      } else if (is_found) {
        found[row] = UnsafeNumericCast<RETURN_TYPE>(position + 1);
      } else {
        validity.SetInvalid(row);
      }
    };
    if (format.validity.CannotHaveNull() && wanted.AreValid()) {
      for (idx_t row = 0; row < count; ++row) {
        write(row, find(lists[format.sel->get_index(row)],
                        wanted.Data()[wanted.IndexOf(row)]));
      }
      return;
    }
    for (idx_t row = 0; row < count; ++row) {
      const auto list = format.sel->get_index(row);
      const auto target = wanted.IndexOf(row);
      const bool is_null = !wanted.IsValid(target);
      if (!format.validity.RowIsValid(list) || (is_null && !FIND_NULLS)) {
        validity.SetInvalid(row);
      } else {
        write(row, is_null ? elements.FirstNull(lists[list])
                           : find(lists[list], wanted.Data()[target]));
      }
    }
  }

  const bool _keeps_list;
  std::optional<ConstantList> _constant;
};

inline std::unique_ptr<FunctionLocalState> InitListSearch(
  ExpressionState&, const BoundFunctionExpression& expr, FunctionData*) {
  const auto& arguments = expr.GetChildren();
  const auto list_class = arguments[0]->GetExpressionClass();
  const bool keeps_list = list_class == ExpressionClass::BOUND_CONSTANT ||
                          list_class == ExpressionClass::BOUND_PARAMETER;
  return VisitElementType(
    arguments[1]->GetReturnType(),
    [&]<typename T> -> std::unique_ptr<FunctionLocalState> {
      return std::make_unique<ListSearch<T>>(keeps_list);
    });
}

//! "Search" each list in the list vector for the corresponding value in the
//! target vector, returning either true/false or the position of the value in
//! the list. The result vector is populated with the result of the search.
//! usually the "source" vector is the list child vector, but it is passed
//! separately to enable searching nested children, for example when searching
//! the keys of a MAP vectors.
template<typename RETURN_TYPE, bool FIND_NULLS = false>
void ListSearchOp(const Vector& lists, const Vector& source,
                  const Vector& targets, Vector& result, idx_t count,
                  ExpressionState& state) {
  VisitElementType(targets.GetType(), [&]<typename T> {
    downCast<ListSearch<T>>(*ExecuteFunctionState::GetFunctionState(state))
      .template Execute<RETURN_TYPE, FIND_NULLS>(lists, source, targets, result,
                                                 count);
  });
}

}  // namespace duckdb
