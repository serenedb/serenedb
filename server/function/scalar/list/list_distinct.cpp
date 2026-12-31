////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#include "iresearch/utils/containers/empty_for.hpp"
#include "iresearch/utils/interrupt_budget.hpp"
#include "iresearch/vector/executor/unary.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/function/scalar/list/list_elements.hpp"
#include "server/planner/expression/cast.hpp"

namespace duckdb {
namespace {

template<typename T, typename Keep>
void VisitDistinctElements(std::span<const T> elements, ElementSet<T>& seen,
                           irs::InterruptBudget& interrupts, Keep&& keep) {
  if (elements.size() <= kFewElements<T>) {
    interrupts.Spend(elements.size());
    for (size_t i = 0; i < elements.size(); ++i) {
      keep(i, !IsAmongFew(elements.first(i), elements[i]));
    }
    return;
  }
  irs::containers::EmptyFor(seen, elements.size());
  for (size_t i = 0; i < elements.size(); ++i) {
    interrupts.Spend(1);
    keep(i, seen.insert(elements[i]).second);
  }
}

void ListDistinctFunction(DataChunk& args, ExpressionState& state,
                          Vector& result) {
  const auto& lists = args.data[0];
  if (lists.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  irs::InterruptBudget interrupts{state.TryGetContext()};
  VisitElementType(ListType::GetChildType(lists.GetType()), [&]<typename T> {
    ListElements<T> elements{lists};
    ListWriter<T> writer{elements, result};
    ElementSet<T> seen;
    UnaryExecutor::Execute<list_entry_t, list_entry_t>(
      elements.Lists(), result, [&](const list_entry_t& list) {
        const auto values = elements.Of(list);
        const auto begin = writer.Size();
        writer.Reserve(values.size());
        VisitDistinctElements(values, seen, interrupts,
                              [&](idx_t i, bool is_new) {
                                writer.Write(list, i, values[i], is_new);
                              });
        return list_entry_t{begin, writer.Size() - begin};
      });
    writer.Finish();
  });
}

void ListUniqueFunction(DataChunk& args, ExpressionState& state,
                        Vector& result) {
  const auto& lists = args.data[0];
  if (lists.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(args.size()));
    return;
  }
  irs::InterruptBudget interrupts{state.TryGetContext()};
  VisitElementType(ListType::GetChildType(lists.GetType()), [&]<typename T> {
    ListElements<T> elements{lists};
    ElementSet<T> seen;
    UnaryExecutor::Execute<list_entry_t, uint64_t>(
      elements.Lists(), result, [&](const list_entry_t& list) {
        uint64_t count = 0;
        VisitDistinctElements(elements.Of(list), seen, interrupts,
                              [&](idx_t, bool is_new) { count += is_new; });
        return count;
      });
  });
}

std::unique_ptr<FunctionData> ListDistinctBind(BindScalarFunctionInput& input) {
  auto& arguments = input.GetArguments();
  arguments[0] = BoundCastExpression::AddArrayCastToList(
    input.GetClientContext(), std::move(arguments[0]));
  if (arguments[0]->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    auto& function = input.GetBoundFunction();
    function.GetArguments()[0] = LogicalType::SQLNULL;
    function.SetReturnType(LogicalType::SQLNULL);
  }
  return nullptr;
}

}  // namespace

ScalarFunction ListDistinctFun::GetFunction() {
  ScalarFunction function({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                          ListDistinctFunction, ListDistinctBind);
  function.GetSignature().AddParameter(
    "list", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return function;
}

ScalarFunction ListUniqueFun::GetFunction() {
  ScalarFunction function({}, LogicalType::UBIGINT, ListUniqueFunction,
                          ListDistinctBind);
  function.GetSignature().AddParameter(
    "list", LogicalType::LIST(LogicalType::TEMPLATE("T")));
  return function;
}

}  // namespace duckdb
