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

#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/interrupt_budget.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/vector/executor/binary.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/list/list_elements.hpp"
#include "server/planner/expression/function.hpp"

namespace duckdb {
namespace {

template<typename T>
class ListSide {
 public:
  explicit ListSide(const Vector& lists)
    : elements{lists},
      _is_constant{lists.GetVectorType() == VectorType::CONSTANT_VECTOR} {}

  bool KeepsSet(std::span<const T> values) const {
    return _is_constant && values.size() > kFewConstants;
  }

  const ElementSet<T>& SetOf(std::span<const T> values,
                             irs::InterruptBudget& interrupts) {
    if (_is_constant && !_set.empty()) {
      return _set;
    }
    irs::containers::EmptyFor(_set, values.size());
    interrupts.Spend(values.size());
    _set.insert(values.begin(), values.end());
    return _set;
  }

  ListElements<T> elements;

 private:
  static constexpr size_t kFewConstants = std::min<size_t>(kFewElements<T>, 16);

  const bool _is_constant;
  ElementSet<T> _set;
};

template<typename Compare>
void CompareLists(const Vector& lhs, const Vector& rhs, Vector& result,
                  Compare&& compare) {
  VisitElementType(CommonElementType(lhs, rhs), [&]<typename T> {
    ListSide<T> left{lhs};
    ListSide<T> right{rhs};
    BinaryExecutor::Execute<list_entry_t, list_entry_t, bool>(
      left.elements.Lists(), right.elements.Lists(), result,
      [&](const list_entry_t& left_list, const list_entry_t& right_list) {
        return compare(left, left.elements.Of(left_list), right,
                       right.elements.Of(right_list));
      });
  });
}

void ListHasAnyFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  irs::InterruptBudget interrupts{state.TryGetContext()};
  CompareLists(args.data[0], args.data[1], result,
               [&]<typename T>(ListSide<T>& left, std::span<const T> lhs,
                               ListSide<T>& right, std::span<const T> rhs) {
                 const bool wants_left =
                   !right.KeepsSet(rhs) &&
                   (left.KeepsSet(lhs) || lhs.size() <= rhs.size());
                 auto& side = wants_left ? left : right;
                 const auto wanted = wants_left ? lhs : rhs;
                 const auto elements = wants_left ? rhs : lhs;
                 if (side.KeepsSet(wanted) || wanted.size() > kFewElements<T>) {
                   const auto& set = side.SetOf(wanted, interrupts);
                   return absl::c_any_of(elements, [&](const T& element) {
                     interrupts.Spend(1);
                     return set.contains(element);
                   });
                 }
                 return absl::c_any_of(wanted, [&](const T& element) {
                   interrupts.Spend(elements.size());
                   return HasElement(elements, element);
                 });
               });
}

void ListHasAllFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  const auto& expression = downCast<BoundFunctionExpression>(state.expr);
  const bool swap = expression.Function().GetName() == "<@";
  irs::InterruptBudget interrupts{state.TryGetContext()};
  CompareLists(
    args.data[swap], args.data[!swap], result,
    [&]<typename T>(ListSide<T>& outer, std::span<const T> elements,
                    ListSide<T>&, std::span<const T> wanted) {
      if (outer.KeepsSet(elements) ||
          std::min(elements.size(), wanted.size()) > kFewElements<T>) {
        const auto& set = outer.SetOf(elements, interrupts);
        return absl::c_all_of(wanted, [&](const T& element) {
          interrupts.Spend(1);
          return set.contains(element);
        });
      }
      return absl::c_all_of(wanted, [&](const T& element) {
        interrupts.Spend(elements.size());
        return HasElement(elements, element);
      });
    });
}

}  // namespace

ScalarFunction ListHasAnyFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::BOOLEAN, ListHasAnyFunction);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return fun;
}

ScalarFunction ListHasAllFun::GetFunction() {
  ScalarFunction fun({}, LogicalType::BOOLEAN, ListHasAllFunction);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return fun;
}

}  // namespace duckdb
