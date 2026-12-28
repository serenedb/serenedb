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

#include <array>
#include <numeric>
#include <utility>

#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/common/vector/vector_iterator.hpp"
#include "iresearch/function/scalar/list/list_elements.hpp"
#include "iresearch/function/scalar/list_functions.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/utils/containers/flat_hash_map.hpp"
#include "iresearch/utils/interrupt_budget.hpp"

namespace duckdb {

template<typename T>
using ElementPositions =
  irs::containers::FlatHashMap<T, idx_t, SQLValueHashFunction<T>,
                               SQLValueEquality<T>>;

template<typename T, typename Emit>
static void VisitFewCommonElements(std::span<const T> few,
                                   std::span<const T> many, Emit&& emit) {
  std::array<T, kFewElements<T>> waiting;
  std::array<uint32_t, kFewElements<T>> positions;
  size_t count = few.size();
  std::copy_n(few.data(), count, waiting.data());
  std::iota(positions.data(), positions.data() + count, 0U);
  for (idx_t i = 0; i < many.size() && count != 0; ++i) {
    const T value = many[i];
    if (!IsAmongFew(std::span<const T>{waiting.data(), count}, value)) {
      continue;
    }
    idx_t position = 0;
    size_t kept = 0;
    for (size_t k = 0; k < count; ++k) {
      if (Equals::Operation(waiting[k], value)) {
        position = positions[k];
      } else {
        waiting[kept] = waiting[k];
        positions[kept++] = positions[k];
      }
    }
    count = kept;
    emit(position, i);
  }
}

template<typename T, typename Emit>
static void VisitCommonElements(std::span<const T> few, std::span<const T> many,
                                irs::InterruptBudget& interrupts,
                                ElementPositions<T>& positions, Emit&& emit) {
  if (few.size() <= kFewElements<T>) {
    interrupts.Spend(few.size() + many.size());
    VisitFewCommonElements(few, many, emit);
    return;
  }
  EmptyFor(positions, few.size());
  for (idx_t i = 0; i < few.size(); ++i) {
    interrupts.Spend(1);
    positions.insert_or_assign(few[i], i);
  }
  auto waiting = positions.size();
  for (idx_t i = 0; i < many.size() && waiting != 0; ++i) {
    interrupts.Spend(1);
    const auto entry = positions.find(many[i]);
    if (entry != positions.end() &&
        entry->second != DConstants::INVALID_INDEX) {
      emit(std::exchange(entry->second, DConstants::INVALID_INDEX), i);
      --waiting;
    }
  }
}

template<typename T>
static void IntersectLists(const Vector& lhs, const Vector& rhs, idx_t count,
                           irs::InterruptBudget& interrupts, Vector& result) {
  ListElements<T> left{lhs};
  ListElements<T> right{rhs};
  ListWriter<T> writer{left, result};
  ElementPositions<T> positions;
  const auto left_lists = left.Lists().template Values<list_entry_t>();
  const auto right_lists = right.Lists().template Values<list_entry_t>();
  auto lists = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t i = 0; i < count; ++i) {
    const auto left_entry = left_lists[i];
    if (!left_entry.IsValid()) {
      lists.WriteNull();
      continue;
    }
    const auto begin = writer.Size();
    if (const auto right_entry = right_lists[i]; right_entry.IsValid()) {
      const auto left_list = left_entry.GetValue();
      const auto right_list = right_entry.GetValue();
      const auto elements = left.Of(left_list);
      const auto others = right.Of(right_list);
      writer.Reserve(elements.size());
      const auto write = [&](idx_t position) {
        writer.Write(left_list, position, elements[position], true);
      };
      if (left_list.length <= right_list.length) {
        VisitCommonElements(elements, others, interrupts, positions,
                            [&](idx_t position, idx_t) { write(position); });
      } else {
        VisitCommonElements(others, elements, interrupts, positions,
                            [&](idx_t, idx_t position) { write(position); });
      }
    }
    lists.WriteValue(list_entry_t{begin, writer.Size() - begin});
  }
  writer.Finish();
}

static void ListIntersectFunction(DataChunk& args, ExpressionState& state,
                                  Vector& result) {
  if (result.GetType() == LogicalType::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  irs::InterruptBudget interrupts{state.TryGetContext()};
  VisitElementType(CommonElementType(args.data[0], args.data[1]),
                   [&]<typename T> {
                     IntersectLists<T>(args.data[0], args.data[1], args.size(),
                                       interrupts, result);
                   });
}

static std::unique_ptr<FunctionData> ListIntersectBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& arguments = input.GetArguments();
  D_ASSERT(input.GetBoundFunction().GetArguments().size() == 2);
  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  arguments[1] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[1]));
  return nullptr;
}

ScalarFunction ListIntersectFun::GetFunction() {
  auto fun = ScalarFunction({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                            ListIntersectFunction, ListIntersectBind);
  fun.GetSignature()
    .AddParameter("list1", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("list2", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  return fun;
}

}  // namespace duckdb
