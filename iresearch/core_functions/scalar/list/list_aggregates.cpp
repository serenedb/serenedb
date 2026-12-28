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

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>

#include <algorithm>
#include <span>
#include <utility>

#include "catalog/builtin.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/function/aggregate/aggregate_runs.hpp"
#include "iresearch/function/function_binder.hpp"
#include "iresearch/planner/expression/bound_aggregate_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/planner/expression_binder.hpp"
#include "iresearch/planner/expression_iterator.hpp"
#include "iresearch/utils/down_cast.hpp"
#include "iresearch/utils/pg/errcodes.hpp"
#include "iresearch/utils/pg/sql_exception_macro.hpp"

namespace duckdb {
namespace {

class ElementUpdate {
 public:
  ElementUpdate(ExpressionState& state,
                const BoundAggregateExpression& aggregate)
    : _state{state}, _aggregate{aggregate} {
    const auto& children = aggregate.GetChildren();
    for (const auto& child : children) {
      _types.push_back(child->GetReturnType());
    }
    const auto more = std::span{children}.subspan(1);
    _takes_runs =
      aggregate.Function().GetStateClusterUpdateCallback() &&
      absl::c_all_of(more, [](const auto& child) {
        return child->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT;
      });
    if (!_takes_runs && !more.empty()) {
      _executor = std::make_unique<ExpressionExecutor>(state);
      for (const auto& child : more) {
        _executor->AddExpression(*child);
      }
      _computed.Initialize(state.GetAllocator(), std::span{_types}.subspan(1));
    }
  }

  void Update(const UnifiedVectorFormat& lists, const data_ptr_t* states,
              idx_t count, const Vector& elements, AggregateInputData& input) {
    DataChunk arguments;
    arguments.InitializeEmpty(_types);
    if (_takes_runs) {
      UpdateRuns(lists, states, count, elements, arguments, input);
    } else {
      UpdateRows(lists, states, count, elements, arguments, input);
    }
  }

 private:
  template<typename Visit>
  static void VisitLists(const UnifiedVectorFormat& lists,
                         const data_ptr_t* states, idx_t count, Visit&& visit) {
    const auto* const entries =
      UnifiedVectorFormat::GetData<list_entry_t>(lists);
    for (idx_t i = 0; i < count; ++i) {
      const auto list = lists.sel->get_index(i);
      if (lists.validity.RowIsValid(list)) {
        visit(entries[list], states[i]);
      }
    }
  }

  void UpdateRuns(const UnifiedVectorFormat& lists, const data_ptr_t* states,
                  idx_t count, const Vector& elements, DataChunk& arguments,
                  AggregateInputData& input) {
    const auto& children = _aggregate.GetChildren();
    arguments.data[0].Reference(elements);
    for (idx_t i = 1; i < children.size(); ++i) {
      arguments.data[i].Reference(
        downCast<BoundConstantExpression>(*children[i]).GetValue(),
        count_t(elements.size()));
    }
    arguments.SetCardinalityUnsafe(elements.size());
    const auto flush = [&] {
      _runs.Update(_aggregate.Function(), arguments, input);
      _state.InterruptCheck();
    };
    VisitLists(lists, states, count, [&](list_entry_t list, data_ptr_t state) {
      while (list.length != 0) {
        const auto rows = std::min<idx_t>(list.length, STANDARD_VECTOR_SIZE);
        _runs.Add(list.offset, rows, state);
        list.offset += rows;
        list.length -= rows;
        if (_runs.Size() == STANDARD_VECTOR_SIZE) {
          flush();
        }
      }
    });
    if (_runs.Size() != 0) {
      flush();
    }
  }

  void UpdateRows(const UnifiedVectorFormat& lists, const data_ptr_t* states,
                  idx_t count, const Vector& elements, DataChunk& arguments,
                  AggregateInputData& input) {
    auto* const rows = _rows.data();
    auto* const row_states =
      FlatVector::GetDataMutable<data_ptr_t>(_row_states);
    idx_t size = 0;
    VisitLists(lists, states, count, [&](list_entry_t list, data_ptr_t state) {
      const auto end = list.offset + list.length;
      for (auto row = list.offset; row < end; ++row) {
        if (size == STANDARD_VECTOR_SIZE) {
          UpdateBatch(std::exchange(size, 0), elements, arguments, input);
        }
        rows[size] = UnsafeNumericCast<sel_t>(row);
        row_states[size++] = state;
      }
    });
    if (size != 0) {
      UpdateBatch(size, elements, arguments, input);
    }
  }

  void UpdateBatch(idx_t size, const Vector& elements, DataChunk& arguments,
                   AggregateInputData& input) {
    _state.InterruptCheck();
    const auto* const rows = _rows.data();
    bool is_range = true;
    for (idx_t i = 0; i < size; ++i) {
      is_range &= rows[i] == static_cast<sel_t>(rows[0] + i);
    }
    if (is_range) {
      arguments.data[0].Slice(elements, rows[0], rows[0] + size);
    } else {
      arguments.data[0].Slice(elements, _rows, size);
    }
    arguments.SetCardinalityUnsafe(size);
    if (_executor) {
      _computed.Reset();
      _executor->Execute(arguments, _computed);
      for (idx_t i = 0; i < _computed.ColumnCount(); ++i) {
        arguments.data[i + 1].Reference(_computed.data[i]);
      }
    }
    FlatVector::SetSize(_row_states, count_t(size));
    _aggregate.Function().GetStateUpdateCallback()(
      arguments.data.data(), input, arguments.ColumnCount(), _row_states, size);
  }

  ExpressionState& _state;
  const BoundAggregateExpression& _aggregate;
  std::vector<LogicalType> _types;
  bool _takes_runs;
  AggregateRuns _runs;
  SelectionVector _rows{STANDARD_VECTOR_SIZE};
  Vector _row_states{LogicalType::POINTER};
  std::unique_ptr<ExpressionExecutor> _executor;
  DataChunk _computed;
};

struct ListAggregatesLocalState : public FunctionLocalState {
  ListAggregatesLocalState(ExpressionState& state,
                           const BoundAggregateExpression& aggregate)
    : arena(BufferAllocator::Get(state.GetContext())),
      elements(state, aggregate) {}

  ArenaAllocator arena;
  ElementUpdate elements;
};

bool ReferencesListElement(const Expression& expr) {
  bool result = false;
  ExpressionIterator::VisitExpression<BoundReferenceExpression>(
    expr, [&](const BoundReferenceExpression&) { result = true; });
  return result;
}

std::unique_ptr<FunctionData> ListAggregatesBindFailure(
  BoundScalarFunction& bound_function) {
  bound_function.GetArguments()[0] = LogicalType::SQLNULL;
  bound_function.SetReturnType(LogicalType::SQLNULL);
  // no bind data, like the other path that binds nothing: the bind data of this
  // function is always a ListAggregatesBindData, so anything else here cannot
  // be told apart from one
  return nullptr;
}

struct ListAggregatesBindData : public FunctionData {
  ListAggregatesBindData(const LogicalType& stype_p,
                         std::unique_ptr<Expression> aggr_expr_p);
  ~ListAggregatesBindData() override;

  LogicalType stype;
  std::unique_ptr<Expression> aggr_expr;

  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<ListAggregatesBindData>(stype, aggr_expr->Copy());
  }

  bool Equals(const FunctionData& other_p) const override {
    auto& other = downCast<ListAggregatesBindData>(other_p);
    return stype == other.stype && aggr_expr->Equals(*other.aggr_expr);
  }
  void Serialize(Serializer& serializer) const {
    serializer.WriteProperty(1, "stype", stype);
    serializer.WriteProperty(2, "aggr_expr", aggr_expr);
  }
  static std::unique_ptr<ListAggregatesBindData> Deserialize(
    Deserializer& deserializer) {
    auto stype = deserializer.ReadProperty<LogicalType>(1, "stype");
    auto aggr_expr =
      deserializer.ReadProperty<std::unique_ptr<Expression>>(2, "aggr_expr");
    auto result = std::make_unique<ListAggregatesBindData>(
      std::move(stype), std::move(aggr_expr));
    return result;
  }

  static void SerializeFunction(Serializer& serializer,
                                const optional_ptr<FunctionData> bind_data_p,
                                const BoundScalarFunction& function) {
    const ListAggregatesBindData* bind_data = nullptr;
    if (bind_data_p) {
      bind_data = &downCast<ListAggregatesBindData>(*bind_data_p);
    }
    serializer.WritePropertyWithDefault(100, "bind_data", bind_data,
                                        (const ListAggregatesBindData*)nullptr);
  }

  static std::unique_ptr<FunctionData> DeserializeFunction(
    Deserializer& deserializer, BoundScalarFunction& bound_function) {
    auto result = deserializer.ReadPropertyWithExplicitDefault<
      std::unique_ptr<ListAggregatesBindData>>(
      100, "bind_data", std::unique_ptr<ListAggregatesBindData>(nullptr));
    if (!result) {
      return ListAggregatesBindFailure(bound_function);
    }
    return std::move(result);
  }
};

ListAggregatesBindData::ListAggregatesBindData(
  const LogicalType& stype_p, std::unique_ptr<Expression> aggr_expr_p)
  : stype(stype_p), aggr_expr(std::move(aggr_expr_p)) {}

ListAggregatesBindData::~ListAggregatesBindData() = default;

std::unique_ptr<FunctionLocalState> ListAggregatesInitLocalState(
  ExpressionState& state, const BoundFunctionExpression& expr,
  FunctionData* bind_data) {
  if (!bind_data) {
    return nullptr;
  }
  return std::make_unique<ListAggregatesLocalState>(
    state, downCast<BoundAggregateExpression>(
             *downCast<ListAggregatesBindData>(*bind_data).aggr_expr));
}

void ListAggregateFunction(DataChunk& args, ExpressionState& state,
                           Vector& result) {
  D_ASSERT(args.ColumnCount() >= 2);
  auto count = args.size();
  Vector& lists = args.data[0];

  // set the result vector
  result.SetVectorType(VectorType::FLAT_VECTOR);
  auto& result_validity = FlatVector::ValidityMutable(result);

  if (lists.GetType().id() == LogicalTypeId::SQLNULL) {
    ConstantVector::SetNull(result, count_t(count));
    return;
  }

  // get the aggregate function
  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ListAggregatesBindData>(*func_expr.BindInfo());
  auto& aggr = downCast<BoundAggregateExpression>(*info.aggr_expr);
  auto& local_state = downCast<ListAggregatesLocalState>(
    *ExecuteFunctionState::GetFunctionState(state));
  auto& allocator = local_state.arena;
  allocator.Reset();
  AggregateFinalizeInputData aggr_input_data(aggr, allocator);

  D_ASSERT(aggr.Function().HasStateUpdateCallback());

  auto& elements = ListVector::GetChildMutable(lists);
  elements.Flatten();

  UnifiedVectorFormat lists_data;
  lists.ToUnifiedFormat(lists_data);
  result_validity.CopySel(lists_data.validity, *lists_data.sel, 0, 0, count);

  // state_buffer holds the state for each list of this chunk
  const idx_t size = aggr.Function().GetStateSize(aggr.BindInfo().get());
  auto state_buffer = std::make_unique_for_overwrite<data_t[]>(size * count);

  // state vector for initialize and finalize
  Vector state_vector(LogicalType::POINTER, count);
  SetStateAddresses(state_vector, state_buffer.get(), size, count);
  const AggregateStates owned_states(aggr.Function(), aggr.BindInfo().get(),
                                     state_vector, count, allocator);
  local_state.elements.Update(lists_data,
                              FlatVector::GetData<data_ptr_t>(state_vector),
                              count, elements, aggr_input_data);

  // finalize all the aggregate states
  aggr.Function().GetStateFinalizeCallback()(state_vector, aggr_input_data,
                                             result, count, 0);
  if (!allocator.IsEmpty()) {
    result.AddAuxiliaryData(std::make_unique<OwnedDataHolder<ArenaAllocator>>(
      std::move(local_state.arena)));
  }
}

std::unique_ptr<FunctionData> ListAggregatesBindFunction(
  ClientContext& context, BoundScalarFunction& bound_function,
  const LogicalType& list_child_type, const AggregateFunction& aggr_function,
  std::vector<std::unique_ptr<Expression>>& arguments) {
  // create the child expression and its type
  std::vector<std::unique_ptr<Expression>> children;
  auto expr =
    std::make_unique<BoundReferenceExpression>(list_child_type, storage_t(0));
  children.push_back(std::move(expr));
  // push any extra arguments into the list aggregate bind
  if (arguments.size() > 2) {
    for (idx_t i = 2; i < arguments.size(); i++) {
      children.push_back(std::move(arguments[i]));
    }
    arguments.resize(2);
  }

  FunctionBinder function_binder(context);
  auto bound_aggr_function =
    function_binder.BindAggregateFunction(aggr_function, std::move(children));
  bound_function.GetArguments()[0] =
    LogicalType::LIST(bound_aggr_function->Function().GetArguments()[0]);

  bound_function.SetReturnType(bound_aggr_function->Function().GetReturnType());
  auto& aggr_children = bound_aggr_function->GetChildrenMutable();
  std::vector<std::reference_wrapper<Expression>> folded_children;
  for (idx_t child_idx = 1; child_idx < aggr_children.size(); child_idx++) {
    auto& child = aggr_children[child_idx];
    if (ReferencesListElement(*child)) {
      continue;
    }
    if (!child->IsFoldable()) {
      throw InvalidInputException(
        "Aggregate function %s is not supported for list_aggr: extra arguments "
        "must be constant",
        bound_aggr_function->ToString());
    }
    child = std::make_unique<BoundConstantExpression>(
      ExpressionExecutor::EvaluateScalar(context, *child));
    folded_children.push_back(*child);
  }

  // Preserve folded SQL arguments without evaluating them again.
  if (folded_children.size() + 2 ==
      bound_function.GetLogicalArguments().size()) {
    for (auto& child : folded_children) {
      arguments.push_back(child.get().Copy());
    }
  }

  return std::make_unique<ListAggregatesBindData>(
    bound_function.GetReturnType(), std::move(bound_aggr_function));
}

std::unique_ptr<FunctionData> ListAggregateBind(
  BindScalarFunctionInput& input) {
  // the list column and the name of the aggregate function
  D_ASSERT(input.GetBoundFunction().GetArguments().size() >= 2);
  D_ASSERT(input.GetArguments().size() >= 2);

  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));

  if (arguments[0]->GetReturnType().id() == LogicalTypeId::SQLNULL) {
    return ListAggregatesBindFailure(bound_function);
  }

  bool is_parameter =
    arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN;
  LogicalType child_type;
  if (is_parameter) {
    child_type = LogicalType::ANY;
  } else if (arguments[0]->GetReturnType().id() == LogicalTypeId::LIST ||
             arguments[0]->GetReturnType().id() == LogicalTypeId::MAP) {
    child_type = ListType::GetChildType(arguments[0]->GetReturnType());
  } else {
    // Unreachable
    throw InvalidInputException(
      "First argument of list aggregate must be a list, map or array");
  }

  const auto function_name =
    absl::AsciiStrToLower(input.GetConstant(1).ToString());
  const auto* aggregate = sdb::catalog::Builtins::Get().Find(
    sdb::catalog::Kind::Aggregate, function_name);
  if (!aggregate) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_FUNCTION),
                    ERR_MSG("aggregate ", function_name, " does not exist"));
  }
  const auto& functions =
    aggregate->As<sdb::catalog::AggregateDefinition>().functions;

  if (is_parameter) {
    bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return nullptr;
  }

  // find a matching aggregate function
  ErrorData error;
  std::vector<LogicalType> types;
  types.push_back(child_type);
  // push any extra arguments into the type list
  for (idx_t i = 2; i < arguments.size(); i++) {
    types.push_back(arguments[i]->GetReturnType());
  }

  FunctionBinder function_binder(context);
  auto best_function_idx =
    function_binder.BindFunction(functions.name, functions, types, error);
  if (!best_function_idx.IsValid()) {
    throw BinderException("No matching aggregate function\n%s",
                          error.Message());
  }

  // found a matching function, bind it as an aggregate
  const auto& best_function =
    *functions.GetFunctionByOffset(best_function_idx.GetIndex());
  if (best_function.GetErrorMode() == FunctionErrors::CAN_THROW_RUNTIME_ERROR) {
    // never clear the error mode here - executing the aggregate can throw
    // regardless of how it is declared
    bound_function.SetErrorMode(FunctionErrors::CAN_THROW_RUNTIME_ERROR);
  }
  return ListAggregatesBindFunction(context, bound_function, child_type,
                                    best_function, arguments);
}

}  // namespace

ScalarFunction ListAggregateFun::GetFunction() {
  auto result =
    ScalarFunction({}, LogicalType::ANY, ListAggregateFunction,
                   ListAggregateBind, nullptr, ListAggregatesInitLocalState);
  result.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
    .AddParameter("function_name", LogicalType::VARCHAR);
  result.SetFallible();
  result.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
  result.GetSignature().AddArgs("args", LogicalType::ANY);
  result.SetSerializeCallback(ListAggregatesBindData::SerializeFunction);
  result.SetDeserializeCallback(ListAggregatesBindData::DeserializeFunction);
  return result;
}

}  // namespace duckdb
