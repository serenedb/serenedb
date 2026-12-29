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

#include <absl/strings/ascii.h>

#include <algorithm>
#include <array>
#include <numeric>
#include <optional>
#include <vector>

#include "iresearch/parallel/parallel_for.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/types/type_util.hpp"
#include "iresearch/types/type_visitor.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/math/arithmetic.hpp"
#include "iresearch/utils/math/numeric_cast.hpp"
#include "iresearch/utils/meta/down_cast.hpp"
#include "iresearch/utils/meta/enum_util.hpp"
#include "iresearch/utils/serializer/deserializer.hpp"
#include "iresearch/utils/serializer/serializer.hpp"
#include "iresearch/utils/sort/key_columns.hpp"
#include "iresearch/vector/list.hpp"
#include "iresearch/vector/operations/create_sort_key.hpp"
#include "iresearch/vector/string.hpp"
#include "server/execution/expression/executor.hpp"
#include "server/execution/sort/parallel_sort.hpp"
#include "server/function/scalar/list/functions.hpp"
#include "server/parser/expression/constant.hpp"
#include "server/parser/expression/function.hpp"
#include "server/planner/expression/cast.hpp"
#include "server/planner/expression/constant.hpp"
#include "server/planner/expression/function.hpp"
#include "server/planner/expression/reference.hpp"
#include "server/planner/expression_binder.hpp"
#include "server/planner/sort_order.hpp"
#include "server/planner/sql_export/expression_exporter.hpp"
#include "server/session/settings/settings.hpp"

namespace duckdb {

struct ListSortBindData : public FunctionData {
  ListSortBindData(OrderType order_type_p, OrderByNullType null_order_p,
                   bool is_grade_up, const LogicalType& return_type_p,
                   const LogicalType& child_type_p, ClientContext& context_p,
                   std::unique_ptr<Expression> sort_key_p = nullptr,
                   std::optional<std::string> default_collation_p = {});
  ~ListSortBindData() override;

  OrderType order_type;
  OrderByNullType null_order;
  bool is_grade_up;
  LogicalType return_type;
  LogicalType child_type;

  std::vector<LogicalType> types;

  ClientContext& context;
  std::unique_ptr<Expression> sort_key;
  std::optional<std::string> default_collation;

 public:
  bool Equals(const FunctionData& other_p) const override;
  std::unique_ptr<FunctionData> Copy() const override;
  static void Serialize(Serializer& serializer,
                        const optional_ptr<FunctionData> bind_data,
                        const BoundScalarFunction&);
  static std::unique_ptr<FunctionData> Deserialize(Deserializer& deserializer,
                                                   BoundScalarFunction&);
};

ListSortBindData::ListSortBindData(
  OrderType order_type_p, OrderByNullType null_order_p, bool is_grade_up_p,
  const LogicalType& return_type_p, const LogicalType& child_type_p,
  ClientContext& context_p, std::unique_ptr<Expression> sort_key_p,
  std::optional<std::string> default_collation_p)
  : order_type(order_type_p),
    null_order(null_order_p),
    is_grade_up(is_grade_up_p),
    return_type(return_type_p),
    child_type(child_type_p),
    context(context_p),
    default_collation(std::move(default_collation_p)) {
  // get the vector types
  types.emplace_back(LogicalType::USMALLINT);
  types.emplace_back(child_type);
  types.emplace_back(LogicalType::UINTEGER);
  D_ASSERT(types.size() == 3);

  if (!sort_key_p) {
    default_collation = Settings::Get<DefaultCollationSetting>(context);
    sort_key_p = std::make_unique<BoundReferenceExpression>(child_type, 1U);
    // Normalize the sort key without changing the sorted values (#25108): push
    // the type's collation (for INTERVAL this wraps the expression in
    // normalized_interval(...), the same normalization comparison operators,
    // ORDER BY and aggregates apply) onto the key expression BEFORE
    // constructing its BoundOrderByNode. The key then byte-compares like ORDER
    // BY, while the list payload keeps the original (non-normalized) values.
    ExpressionBinder::PushCollation(context, sort_key_p, child_type);
  }
  sort_key = std::move(sort_key_p);
}

std::unique_ptr<FunctionData> ListSortBindData::Copy() const {
  return std::make_unique<ListSortBindData>(
    order_type, null_order, is_grade_up, return_type, child_type, context,
    sort_key->Copy(), default_collation);
}

bool ListSortBindData::Equals(const FunctionData& other_p) const {
  auto& other = downCast<ListSortBindData>(other_p);
  return order_type == other.order_type && null_order == other.null_order &&
         return_type == other.return_type && child_type == other.child_type &&
         is_grade_up == other.is_grade_up &&
         Expression::Equals(sort_key, other.sort_key) &&
         default_collation == other.default_collation;
}

void ListSortBindData::Serialize(Serializer& serializer,
                                 const optional_ptr<FunctionData> bind_data,
                                 const BoundScalarFunction&) {
  auto& data = downCast<ListSortBindData>(*bind_data);
  serializer.WriteProperty(100, "order_type", data.order_type);
  serializer.WriteProperty(101, "null_order", data.null_order);
  serializer.WriteProperty(102, "return_type", data.return_type);
  serializer.WriteProperty(103, "child_type", data.child_type);
  serializer.WriteProperty(104, "is_grade_up", data.is_grade_up);
  serializer.WriteProperty(105, "sort_key", data.sort_key);
  serializer.WritePropertyWithDefault(106, "default_collation",
                                      data.default_collation);
}

std::unique_ptr<FunctionData> ListSortBindData::Deserialize(
  Deserializer& deserializer, BoundScalarFunction&) {
  auto order_type = deserializer.ReadProperty<OrderType>(100, "order_type");
  auto null_order =
    deserializer.ReadProperty<OrderByNullType>(101, "null_order");
  auto return_type = deserializer.ReadProperty<LogicalType>(102, "return_type");
  auto child_type = deserializer.ReadProperty<LogicalType>(103, "child_type");
  auto is_grade_up = deserializer.ReadProperty<bool>(104, "is_grade_up");
  auto sort_key =
    deserializer.ReadProperty<std::unique_ptr<Expression>>(105, "sort_key");
  auto default_collation =
    deserializer.ReadPropertyWithDefault<std::optional<std::string>>(
      106, "default_collation");
  auto& context = deserializer.Get<ClientContext&>();
  return std::make_unique<ListSortBindData>(
    order_type, null_order, is_grade_up, return_type, child_type, context,
    std::move(sort_key), std::move(default_collation));
}

ListSortBindData::~ListSortBindData() = default;

namespace {

constexpr idx_t ELEMENTS_PER_TASK = idx_t(1) << 16;

idx_t TasksFor(const idx_t elements) {
  return irs::math::DivCeil64(elements, ELEMENTS_PER_TASK);
}

class ListSortKeys {
 public:
  ListSortKeys(ClientContext& context, const ListSortBindData& info)
    : info(info),
      is_element(info.sort_key->GetExpressionClass() ==
                 ExpressionClass::BOUND_REF),
      executor(context) {
    if (!is_element) {
      executor.AddExpression(*info.sort_key);
      input.InitializeEmpty(info.types);
    }
  }

  Vector Of(const Vector& child, const SelectionVector& sel,
            const idx_t count) {
    Vector elements(child, sel, count);
    if (is_element) {
      return elements;
    }
    input.Reset();
    input.data[0].Reference(Value(info.types[0]), count_t(count));
    input.data[1].Reference(elements);
    input.data[2].Reference(Value(info.types[2]), count_t(count));
    input.SetCardinalityUnsafe(count);
    Vector values(info.sort_key->GetReturnType(), count);
    executor.ExecuteExpression(input, values);
    return values;
  }

 private:
  const ListSortBindData& info;
  const bool is_element;
  ExpressionExecutor executor;
  DataChunk input;
};

std::array<LogicalType, 2> ListSortKeyTypes(const ListSortBindData& info) {
  return {info.sort_key->GetReturnType(), LogicalType::UINTEGER};
}

std::array<OrderModifiers, 2> ListSortKeyModifiers(
  const ListSortBindData& info) {
  return {OrderModifiers(info.order_type, info.null_order), OrderModifiers()};
}

struct ListToSort {
  idx_t offset;
  idx_t length;
  idx_t begin;

  bool IsLong() const { return length >= 2 * ELEMENTS_PER_TASK; }
};

struct ListSortLocalState : public FunctionLocalState {
  ListSortLocalState(ClientContext& context, const ListSortBindData& info)
    : element_keys(context, info),
      keys(ListSortKeyTypes(info), ListSortKeyModifiers(info), 0,
           irs::KeyColumns::TextOwner::Caller) {
    key_chunk.Initialize(context, ListSortKeyTypes(info), {false, true});
  }

  std::vector<ListToSort> lists;
  ListSortKeys element_keys;
  DataChunk key_chunk;
  std::vector<Vector> key_vectors;
  irs::KeyColumns keys;
  irs::ScratchVector<sel_t> positions;
  irs::ScratchVector<sel_t> order;
};

std::unique_ptr<FunctionLocalState> ListSortInitLocalState(
  ExpressionState& state, const BoundFunctionExpression&,
  FunctionData* bind_data) {
  return std::make_unique<ListSortLocalState>(
    state.GetContext(), downCast<ListSortBindData>(*bind_data));
}

void SortShortLists(ListSortLocalState& lstate, const Vector& child,
                    sel_t* order) {
  idx_t rows = 0;
  for (const auto& list : lstate.lists) {
    rows += list.IsLong() ? 0 : list.length;
  }
  auto* position = irs::RoomFor(lstate.positions, rows);
  for (const auto& list : lstate.lists) {
    if (!list.IsLong()) {
      std::iota(position, position + list.length,
                UnsafeNumericCast<sel_t>(list.offset));
      position += list.length;
    }
  }
  lstate.keys.Clear();
  lstate.key_vectors.clear();
  for (idx_t begin = 0; begin < rows; begin += STANDARD_VECTOR_SIZE) {
    const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, rows - begin);
    const SelectionVector sel(lstate.positions.data() + begin, count);
    auto& key_chunk = lstate.key_chunk;
    key_chunk.Reset();
    key_chunk.data[0].Reference(lstate.key_vectors.emplace_back(
      lstate.element_keys.Of(child, sel, count)));
    auto* const places =
      FlatVector::GetDataMutable<uint32_t>(key_chunk.data[1]);
    std::iota(places, places + count, UnsafeNumericCast<uint32_t>(begin));
    key_chunk.SetChildCardinality(count);
    lstate.keys.Append(key_chunk);
  }
  irs::KeyColumns::Sorter sorter(lstate.keys);
  idx_t begin = 0;
  for (const auto& list : lstate.lists) {
    if (!list.IsLong()) {
      sorter.Sort(begin, begin + list.length, order + list.begin);
      begin += list.length;
    }
  }
}

void SortLongList(ClientContext& context, const ListSortBindData& info,
                  const Vector& child, const ListToSort& list, sel_t* order) {
  const auto types = ListSortKeyTypes(info);
  const auto modifiers = ListSortKeyModifiers(info);
  const std::array<idx_t, 1> position{1};
  irs::ParallelSort sort(context, types, {{0, modifiers[0]}, {1, modifiers[1]}},
                         position, list.length,
                         irs::RowSorter::Reader::PassesRowsOn);
  sort.Append(TasksFor(list.length), [&](const idx_t task, const auto& append) {
    ListSortKeys element_keys(context, info);
    DataChunk rows;
    rows.Initialize(context, types, {false, true});
    const auto end = std::min((task + 1) * ELEMENTS_PER_TASK, list.length);
    for (auto begin = task * ELEMENTS_PER_TASK; begin < end;
         begin += rows.size()) {
      const auto count = std::min<idx_t>(STANDARD_VECTOR_SIZE, end - begin);
      rows.Reset();
      rows.data[0].Reference(element_keys.Of(
        child, SelectionVector(list.offset + begin, count), count));
      auto* const places = FlatVector::GetDataMutable<uint32_t>(rows.data[1]);
      std::iota(places, places + count, UnsafeNumericCast<uint32_t>(begin));
      rows.SetChildCardinality(count);
      append(rows);
    }
  });
  sort.ReadRows([&](const idx_t row, const DataChunk& rows) {
    std::copy_n(FlatVector::GetData<uint32_t>(rows.data[0]), rows.size(),
                order + row);
  });
}

void AppendElements(ClientContext& context, Vector& result, const Vector& child,
                    sel_t* order, const idx_t count) {
  const auto type = child.GetType().InternalType();
  const bool is_text = type == PhysicalType::VARCHAR;
  if (!is_text && !TypeIsConstantSize(type)) {
    ListVector::Append(result, child, SelectionVector(order, count), count);
    return;
  }
  const auto first = ListVector::GetListSize(result);
  const auto last = first + count;
  ListVector::Reserve(result, last);
  auto& target = ListVector::GetChildMutable(result);
  if (is_text) {
    StringVector::AddHeapReference(target, child);
  }
  UnifiedVectorFormat format;
  child.ToUnifiedFormat(format);
  auto& validity = FlatVector::ValidityMutable(target);
  const bool can_have_null = format.validity.CanHaveNull();
  if (can_have_null) {
    validity.EnsureWritable();
  }
  VisitPhysicalType<true>(type, [&]<typename T>() {
    const auto* const from = UnifiedVectorFormat::GetData<T>(format);
    auto* const to = FlatVector::GetDataMutable<T>(target);
    const auto copy = [&](const idx_t begin, const idx_t end) {
      for (auto i = begin; i < end; ++i) {
        const auto at = format.sel->get_index(order[i - first]);
        if (can_have_null && !format.validity.RowIsValid(at)) {
          validity.SetInvalid(i);
        } else {
          to[i] = from[at];
        }
      }
    };
    if (count < 2 * ELEMENTS_PER_TASK) {
      copy(first, last);
      return;
    }
    irs::ParallelFor(context, TasksFor(last), [&](const idx_t task) {
      copy(std::max(task * ELEMENTS_PER_TASK, first),
           std::min((task + 1) * ELEMENTS_PER_TASK, last));
    });
  });
  ListVector::SetListSize(result, last);
}

}  // namespace

static void ListSortFunction(DataChunk& args, ExpressionState& state,
                             Vector& result) {
  D_ASSERT(args.ColumnCount() >= 1 && args.ColumnCount() <= 3);
  const auto count = args.size();
  const Vector& input_lists = args.data[0];

  result.SetVectorType(VectorType::FLAT_VECTOR);
  if (input_lists.GetType().id() == LogicalTypeId::SQLNULL) {
    FlatVector::ValidityMutable(result).SetInvalid(0);
    return;
  }

  auto& func_expr = downCast<BoundFunctionExpression>(state.expr);
  auto& info = downCast<ListSortBindData>(*func_expr.BindInfo());
  auto& lstate = downCast<ListSortLocalState>(
    *ExecuteFunctionState::GetFunctionState(state));
  auto& child = ListVector::GetChild(input_lists);

  const auto result_offset = ListVector::GetListSize(result);
  idx_t total = 0;
  lstate.lists.clear();
  const auto input_entries = input_lists.Values<list_entry_t>();
  auto entries = FlatVector::Writer<list_entry_t>(result, count);
  for (idx_t i = 0; i < count; i++) {
    const auto entry = input_entries[i];
    if (!entry.IsValid()) {
      entries.WriteNull();
      continue;
    }
    const auto& list = entry.GetValue();
    entries.WriteValue(list_entry_t(result_offset + total, list.length));
    lstate.lists.push_back(
      {.offset = list.offset, .length = list.length, .begin = total});
    total += list.length;
  }

  auto* const order = irs::RoomFor(lstate.order, total);
  SortShortLists(lstate, child, order);
  for (const auto& list : lstate.lists) {
    if (list.IsLong()) {
      SortLongList(state.GetContext(), info, child, list, order + list.begin);
    }
    const auto first =
      info.is_grade_up ? 1 : UnsafeNumericCast<sel_t>(list.offset);
    for (idx_t k = 0; k < list.length; k++) {
      order[list.begin + k] += first;
    }
  }

  if (!info.is_grade_up) {
    AppendElements(state.GetContext(), result, child, order, total);
    return;
  }
  ListVector::Reserve(result, result_offset + total);
  std::copy_n(
    order, total,
    FlatVector::GetDataMutable<int64_t>(ListVector::GetChildMutable(result)) +
      result_offset);
  ListVector::SetListSize(result, result_offset + total);
}

static std::unique_ptr<FunctionData> ListSortBind(
  ClientContext& context, BoundScalarFunction& bound_function,
  std::span<std::unique_ptr<Expression>> arguments, OrderType order,
  OrderByNullType null_order) {
  LogicalType child_type;
  if (arguments[0]->GetReturnType() == LogicalTypeId::UNKNOWN) {
    bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    child_type = bound_function.GetReturnType();
    return std::make_unique<ListSortBindData>(order, null_order, false,
                                              bound_function.GetReturnType(),
                                              child_type, context);
  }

  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("list_sort can only operate on LISTs"));
  }
  child_type = ListType::GetChildType(arguments[0]->GetReturnType());

  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  bound_function.SetReturnType(arguments[0]->GetReturnType());

  return std::make_unique<ListSortBindData>(order, null_order, false,
                                            bound_function.GetReturnType(),
                                            child_type, context);
}

template<typename T>
static T GetOrder(const Value& order_value, T if_true, T if_false) {
  if (order_value.type().id() == LogicalTypeId::BOOLEAN &&
      !order_value.IsNull()) {
    return BooleanValue::Get(order_value) ? if_true : if_false;
  }
  auto order_name = absl::AsciiStrToUpper(order_value.ToString());
  return EnumFromString<T>(order_name);
}

struct ListOrder {
  OrderType order = OrderType::ORDER_DEFAULT;
  OrderByNullType nulls = OrderByNullType::ORDER_DEFAULT;
};

static ListOrder TakeOrder(BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  D_ASSERT(!arguments.empty() && arguments.size() <= 3);
  ListOrder result;
  if (arguments.size() >= 2) {
    const auto order = input.GetConstant(1);
    result.order = GetOrder(order, OrderType::DESCENDING, OrderType::ASCENDING);
    if (order.type().id() == LogicalTypeId::BOOLEAN) {
      result.nulls = result.order == OrderType::DESCENDING
                       ? OrderByNullType::NULLS_FIRST
                       : OrderByNullType::NULLS_LAST;
    }
  }
  if (arguments.size() == 3) {
    result.nulls = GetOrder(input.GetConstant(2), OrderByNullType::NULLS_FIRST,
                            OrderByNullType::NULLS_LAST);
  }
  result.order = ResolveOrder(context, result.order);
  result.nulls = ResolveNullOrder(context, result.order, result.nulls);

  auto& types = function.GetArguments();
  arguments.resize(1);
  types.resize(1);
  const bool ascending = result.order == OrderType::ASCENDING;
  const bool nulls_first = result.nulls == OrderByNullType::NULLS_FIRST;
  if (!ascending || nulls_first) {
    for (const auto* text : {ascending ? "ASC" : "DESC",
                             nulls_first ? "NULLS FIRST" : "NULLS LAST"}) {
      arguments.push_back(
        std::make_unique<BoundConstantExpression>(Value(text)));
      types.push_back(LogicalType::VARCHAR);
    }
  }
  function.SetNamedArguments(arguments.size(), {});
  return result;
}

static std::unique_ptr<FunctionData> ListGradeUpBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  const auto [order, null_order] = TakeOrder(input);

  if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
    bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
    bound_function.SetReturnType(LogicalType::SQLNULL);
    return std::make_unique<ListSortBindData>(
      order, null_order, true, bound_function.GetReturnType(),
      bound_function.GetReturnType(), context);
  }

  arguments[0] =
    BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
  if (arguments[0]->GetReturnType().id() != LogicalTypeId::LIST) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("list_grade_up can only operate on LISTs"));
  }

  bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
  bound_function.SetReturnType(LogicalType::LIST(LogicalTypeId::BIGINT));
  auto child_type = ListType::GetChildType(arguments[0]->GetReturnType());
  return std::make_unique<ListSortBindData>(order, null_order, true,
                                            bound_function.GetReturnType(),
                                            child_type, context);
}

static std::unique_ptr<FunctionData> ListNormalSortBind(
  BindScalarFunctionInput& input) {
  const auto [order, null_order] = TakeOrder(input);
  return ListSortBind(input.GetClientContext(), input.GetBoundFunction(),
                      input.GetArguments(), order, null_order);
}

static std::unique_ptr<FunctionData> ListReverseSortBind(
  BindScalarFunctionInput& input) {
  auto& context = input.GetClientContext();
  auto& bound_function = input.GetBoundFunction();
  auto& arguments = input.GetArguments();
  auto order = OrderType::ORDER_DEFAULT;
  auto null_order = OrderByNullType::ORDER_DEFAULT;

  if (arguments.size() == 2) {
    null_order = GetOrder(input.GetConstant(1), OrderByNullType::NULLS_FIRST,
                          OrderByNullType::NULLS_LAST);
  }
  order = ResolveOrder(context, order);
  switch (order) {
    case OrderType::ASCENDING:
      order = OrderType::DESCENDING;
      break;
    case OrderType::DESCENDING:
      order = OrderType::ASCENDING;
      break;
    default:
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                      ERR_MSG("Unexpected order type in list reverse sort"));
  }
  null_order = ResolveNullOrder(context, order, null_order);
  return ListSortBind(context, bound_function, arguments, order, null_order);
}

static std::unique_ptr<ParsedExpression> ListSortUnbind(
  FunctionUnbindInput& input) {
  if (input.children.empty() || !input.expression.BindInfo()) {
    return nullptr;
  }
  auto& data = downCast<ListSortBindData>(*input.expression.BindInfo());
  if (!data.default_collation ||
      TypeVisitor::Contains(data.child_type, [](const LogicalType& type) {
        return type.IsNamed();
      })) {
    return nullptr;
  }
  auto type =
    TypeVisitor::VisitReplace(data.child_type, [&](const LogicalType& child) {
      if (child.id() == LogicalTypeId::VARCHAR &&
          StringType::GetCollation(child).empty()) {
        return LogicalType::VARCHAR_COLLATION(
          data.default_collation->empty() ? "binary" : *data.default_collation);
      }
      return child;
    });
  auto witness = BoundExpressionSQLExporter::Export(
    BoundConstantExpression(Value(LogicalType::LIST(type))), {});
  if (witness.HasError()) {
    return nullptr;
  }
  std::vector<std::unique_ptr<ParsedExpression>> cast_children;
  cast_children.push_back(std::move(input.children[0]));
  cast_children.push_back(std::move(witness.GetValue()));
  std::vector<std::unique_ptr<ParsedExpression>> children;
  children.push_back(
    FunctionExpression::Builtin("cast_to_type", std::move(cast_children)));
  children.push_back(ConstantExpression::String(
    data.order_type == OrderType::ASCENDING ? "ASC" : "DESC"));
  children.push_back(ConstantExpression::String(
    data.null_order == OrderByNullType::NULLS_FIRST ? "NULLS FIRST"
                                                    : "NULLS LAST"));
  auto result_type = BoundExpressionSQLExporter::Export(
    BoundConstantExpression(Value(data.return_type)), {});
  if (result_type.HasError()) {
    return nullptr;
  }
  std::vector<std::unique_ptr<ParsedExpression>> result;
  result.push_back(FunctionExpression::Builtin(
    data.is_grade_up ? "list_grade_up" : "list_sort", std::move(children)));
  result.push_back(std::move(result_type.GetValue()));
  return FunctionExpression::Builtin("cast_to_type", std::move(result));
}

static void SetListSortCallbacks(ScalarFunction& function) {
  function.SetInitStateCallback(ListSortInitLocalState);
  function.SetUnbindCallback(ListSortUnbind);
  function.SetSerializeCallback(ListSortBindData::Serialize);
  function.SetDeserializeCallback(ListSortBindData::Deserialize);
}

ScalarFunctionSet ListSortFun::GetFunctions() {
  ScalarFunctionSet list_sort;
  const auto add =
    [&](
      std::initializer_list<std::pair<std::string_view, LogicalType>> orders) {
      ScalarFunction sort({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                          ListSortFunction, ListNormalSortBind);
      sort.GetSignature().AddParameter(
        "list", LogicalType::LIST(LogicalType::TEMPLATE("T")));
      for (const auto& [name, type] : orders) {
        sort.GetSignature().AddParameter(name, type);
      }
      SetListSortCallbacks(sort);
      list_sort.AddFunction(std::move(sort));
    };
  add({});
  add({{"sort_order", LogicalType::VARCHAR}});
  add({{"sort_order", LogicalType::VARCHAR},
       {"null_order", LogicalType::VARCHAR}});
  add({{"descending", LogicalType::BOOLEAN}});
  add({{"descending", LogicalType::BOOLEAN},
       {"nulls_first", LogicalType::BOOLEAN}});
  return list_sort;
}

ScalarFunctionSet ListGradeUpFun::GetFunctions() {
  // one parameter: list
  ScalarFunction sort({}, LogicalType::LIST(LogicalType::BIGINT),
                      ListSortFunction, ListGradeUpBind);
  sort.GetSignature().AddParameter(
    "list", LogicalType::LIST(LogicalType::TEMPLATE("T")));

  // two parameters: list, order
  ScalarFunction sort_order({}, LogicalType::LIST(LogicalType::BIGINT),
                            ListSortFunction, ListGradeUpBind);
  sort_order.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("sort_order", LogicalType::VARCHAR);

  // three parameters: list, order, null order
  ScalarFunction sort_orders({}, LogicalType::LIST(LogicalType::BIGINT),
                             ListSortFunction, ListGradeUpBind);
  sort_orders.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("sort_order", LogicalType::VARCHAR)
    .AddParameter("null_order", LogicalType::VARCHAR);
  SetListSortCallbacks(sort);
  SetListSortCallbacks(sort_order);
  SetListSortCallbacks(sort_orders);

  ScalarFunctionSet list_grade_up;
  list_grade_up.AddFunction(sort);
  list_grade_up.AddFunction(sort_order);
  list_grade_up.AddFunction(sort_orders);
  return list_grade_up;
}

ScalarFunctionSet ListReverseSortFun::GetFunctions() {
  // one parameter: list
  ScalarFunction sort_reverse({}, LogicalType::LIST(LogicalType::TEMPLATE("T")),
                              ListSortFunction, ListReverseSortBind);
  sort_reverse.GetSignature().AddParameter(
    "list", LogicalType::LIST(LogicalType::TEMPLATE("T")));

  // two parameters: list, null order
  ScalarFunction sort_reverse_null_order(
    {}, LogicalType::LIST(LogicalType::TEMPLATE("T")), ListSortFunction,
    ListReverseSortBind);
  sort_reverse_null_order.GetSignature()
    .AddParameter("list", LogicalType::LIST(LogicalType::TEMPLATE("T")))
    .AddParameter("null_order", LogicalType::VARCHAR);
  SetListSortCallbacks(sort_reverse);
  SetListSortCallbacks(sort_reverse_null_order);

  ScalarFunctionSet list_reverse_sort;
  list_reverse_sort.AddFunction(sort_reverse);
  list_reverse_sort.AddFunction(sort_reverse_null_order);
  return list_reverse_sort;
}

}  // namespace duckdb
