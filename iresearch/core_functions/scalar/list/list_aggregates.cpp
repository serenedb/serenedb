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

#include <absl/strings/ascii.h>

#include <numeric>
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

class ElementBatch {
 public:
  void Initialize(ExpressionState& state,
                  const BoundAggregateExpression& aggregate) {
    std::vector<LogicalType> types;
    std::vector<LogicalType> computed_types;
    for (const auto& child : aggregate.GetChildren()) {
      types.push_back(child->GetReturnType());
      if (types.size() == 1 ||
          child->GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
        continue;
      }
      if (!_executor) {
        _executor = std::make_unique<ExpressionExecutor>(state);
      }
      _executor->AddExpression(*child);
      computed_types.push_back(child->GetReturnType());
    }
    _arguments.InitializeEmpty(types);
    if (_executor) {
      _elements.InitializeEmpty(std::span{types}.first(1));
      _computed.Initialize(state.GetAllocator(), computed_types);
    }
  }

  template<typename Flush>
  void AddLists(const UnifiedVectorFormat& lists, const data_ptr_t* states,
                idx_t count, bool takes_runs, ValidityMask& result_validity,
                Flush&& flush) {
    _takes_runs = takes_runs;
    _size = 0;
    _runs.Clear();
    const auto visit = [&](auto&& add) {
      const auto* const entries =
        UnifiedVectorFormat::GetData<list_entry_t>(lists);
      for (idx_t i = 0; i < count; ++i) {
        const auto list = lists.sel->get_index(i);
        if (lists.validity.RowIsValid(list)) {
          add(entries[list], states[i]);
        } else {
          result_validity.SetInvalid(i);
        }
      }
    };
    if (takes_runs) {
      visit([&](list_entry_t list, data_ptr_t state) {
        AddRun(list, state, flush);
      });
    } else {
      auto* const rows = _rows.data();
      auto* const row_states = FlatVector::GetDataMutable<data_ptr_t>(_states);
      idx_t size = 0;
      visit([&](const list_entry_t& list, data_ptr_t state) {
        const auto end = list.offset + list.length;
        for (auto row = list.offset; row < end; ++row) {
          if (size == STANDARD_VECTOR_SIZE) {
            _size = std::exchange(size, 0);
            flush();
          }
          rows[size] = UnsafeNumericCast<sel_t>(row);
          row_states[size++] = state;
        }
      });
      _size = size;
    }
    if (_size != 0) {
      flush();
    }
  }

  void Update(const BoundAggregateExpression& aggregate, const Vector& elements,
              AggregateInputData& input) {
    if (!_takes_runs) {
      _begin = _rows.get_index(0);
      _is_range = true;
      for (idx_t i = 0; i < _size; ++i) {
        _is_range &= _rows.data()[i] == static_cast<sel_t>(_begin + i);
      }
    }
    auto& values = _arguments.data[0];
    if (_is_range) {
      values.Slice(elements, _begin, _begin + _size);
    } else {
      values.Slice(elements, _rows, _size);
    }
    if (_executor) {
      _elements.data[0].Reference(values);
      _elements.SetCardinalityUnsafe(_size);
      _computed.Reset();
      _executor->Execute(_elements, _computed);
    }
    const auto& children = aggregate.GetChildren();
    for (idx_t i = 1, computed = 0; i < children.size(); ++i) {
      auto& argument = _arguments.data[i];
      if (children[i]->GetExpressionClass() ==
          ExpressionClass::BOUND_CONSTANT) {
        argument.Reference(
          downCast<BoundConstantExpression>(*children[i]).GetValue(),
          count_t(_size));
      } else {
        argument.Reference(_computed.data[computed++]);
      }
    }
    _arguments.SetCardinalityUnsafe(_size);
    const auto& function = aggregate.Function();
    if (_takes_runs) {
      _runs.Update(function, _arguments, input);
    } else {
      FlatVector::SetSize(_states, count_t(_size));
      function.GetStateUpdateCallback()(_arguments.data.data(), input,
                                        _arguments.ColumnCount(), _states,
                                        _size);
    }
    _size = 0;
  }

 private:
  template<typename Flush>
  void AddRun(list_entry_t list, data_ptr_t state, Flush&& flush) {
    while (list.length != 0) {
      if (_size == STANDARD_VECTOR_SIZE) {
        flush();
      }
      const auto count = std::min(list.length, STANDARD_VECTOR_SIZE - _size);
      if (_size == 0) {
        _begin = list.offset;
        _is_range = true;
      } else if (_is_range && list.offset != _begin + _size) {
        std::iota(_rows.data(), _rows.data() + _size, _begin);
        _is_range = false;
      }
      if (!_is_range) {
        std::iota(_rows.data() + _size, _rows.data() + _size + count,
                  list.offset);
      }
      _runs.Add(_size, state);
      _size += count;
      list.offset += count;
      list.length -= count;
    }
  }

  bool _takes_runs = false;
  bool _is_range = true;
  idx_t _begin = 0;
  idx_t _size = 0;
  SelectionVector _rows{STANDARD_VECTOR_SIZE};
  Vector _states{LogicalType::POINTER};
  std::unique_ptr<ExpressionExecutor> _executor;
  DataChunk _elements;
  DataChunk _computed;
  DataChunk _arguments;
  AggregateRuns _runs;
};

struct ListAggregatesLocalState : public FunctionLocalState {
  explicit ListAggregatesLocalState(Allocator& allocator) : arena(allocator) {}

  ArenaAllocator arena;
  ElementBatch batch;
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
  auto result = std::make_unique<ListAggregatesLocalState>(
    BufferAllocator::Get(state.GetContext()));
  if (!bind_data) {
    return std::move(result);
  }
  result->batch.Initialize(
    state, downCast<BoundAggregateExpression>(
             *downCast<ListAggregatesBindData>(*bind_data).aggr_expr));
  return std::move(result);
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
  auto list_entries = UnifiedVectorFormat::GetData<list_entry_t>(lists_data);

  // state_buffer holds the state for each list of this chunk
  const idx_t size = aggr.Function().GetStateSize(aggr.BindInfo().get());
  auto state_buffer = std::make_unique_for_overwrite<data_t[]>(size * count);

  // state vector for initialize and finalize
  Vector state_vector(LogicalType::POINTER, count);
  SetStateAddresses(state_vector, state_buffer.get(), size, count);
  const AggregateStates owned_states(aggr.Function(), aggr.BindInfo().get(),
                                     state_vector, count, allocator);
  auto states = FlatVector::GetData<data_ptr_t>(state_vector);

  idx_t element_count = elements.size();
  if (lists.GetVectorType() == VectorType::DICTIONARY_VECTOR) {
    element_count = 0;
    for (idx_t i = 0; i < count; i++) {
      const auto lists_index = lists_data.sel->get_index(i);
      if (lists_data.validity.RowIsValid(lists_index)) {
        element_count += list_entries[lists_index].length;
      }
    }
  }
  auto& batch = local_state.batch;
  batch.AddLists(lists_data, states, count,
                 aggr.Function().GetStateClusterUpdateCallback() &&
                   element_count >= count * ClusteredAggr::RUNLENGTH_THRESHOLD,
                 result_validity, [&] {
                   state.InterruptCheck();
                   batch.Update(aggr, elements, aggr_input_data);
                 });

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
