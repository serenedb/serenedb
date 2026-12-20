#include "iresearch/common/type_visitor.hpp"
#include "iresearch/parser/expression/function_expression.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/planner/bound_expression_sql_exporter.hpp"
#include "iresearch/planner/expression/bound_constant_expression.hpp"
#include "iresearch/common/vector/list_vector.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/core_functions/scalar/list_functions.hpp"
#include "iresearch/common/enum_util.hpp"
#include "iresearch/common/numeric_utils.hpp"
#include "iresearch/common/serializer/deserializer.hpp"
#include "iresearch/common/serializer/serializer.hpp"
#include "iresearch/planner/expression/bound_function_expression.hpp"
#include "iresearch/planner/expression/bound_cast_expression.hpp"
#include "iresearch/execution/expression_executor.hpp"
#include "iresearch/planner/expression/bound_reference_expression.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/settings.hpp"
#include "iresearch/common/sorting/key_columns.hpp"
#include "iresearch/function/create_sort_key.hpp"
#include "iresearch/planner/expression_binder.hpp"

#include <absl/strings/ascii.h>

#include <array>
#include <optional>

namespace duckdb {

struct ListSortBindData : public FunctionData {
	ListSortBindData(OrderType order_type_p, OrderByNullType null_order_p, bool is_grade_up,
	                 const LogicalType &return_type_p, const LogicalType &child_type_p, ClientContext &context_p,
	                 std::unique_ptr<Expression> sort_key_p = nullptr, std::optional<std::string> default_collation_p = {});
	~ListSortBindData() override;

	OrderType order_type;
	OrderByNullType null_order;
	LogicalType return_type;
	LogicalType child_type;
	bool is_grade_up;

	std::vector<LogicalType> types;

	ClientContext &context;
	std::unique_ptr<Expression> sort_key;
	std::optional<std::string> default_collation;

public:
	bool Equals(const FunctionData &other_p) const override;
	std::unique_ptr<FunctionData> Copy() const override;
	static void Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
	                      const BoundScalarFunction &);
	static std::unique_ptr<FunctionData> Deserialize(Deserializer &deserializer, BoundScalarFunction &);
};

ListSortBindData::ListSortBindData(OrderType order_type_p, OrderByNullType null_order_p, bool is_grade_up_p,
                                   const LogicalType &return_type_p, const LogicalType &child_type_p,
                                   ClientContext &context_p, std::unique_ptr<Expression> sort_key_p,
                                   std::optional<std::string> default_collation_p)
    : order_type(order_type_p), null_order(null_order_p), return_type(return_type_p), child_type(child_type_p),
      is_grade_up(is_grade_up_p), context(context_p), default_collation(std::move(default_collation_p)) {
	// get the vector types
	types.emplace_back(LogicalType::USMALLINT);
	types.emplace_back(child_type);
	types.emplace_back(LogicalType::UINTEGER);
	D_ASSERT(types.size() == 3);

	if (!sort_key_p) {
		default_collation = Settings::Get<DefaultCollationSetting>(context);
		sort_key_p = std::make_unique<BoundReferenceExpression>(child_type, 1U);
		// Normalize the sort key without changing the sorted values (#25108): push the
		// type's collation (for INTERVAL this wraps the expression in
		// normalized_interval(...), the same normalization comparison operators, ORDER BY
		// and aggregates apply) onto the key expression BEFORE constructing its
		// BoundOrderByNode. The key then byte-compares like ORDER BY, while the list
		// payload keeps the original (non-normalized) values.
		ExpressionBinder::PushCollation(context, sort_key_p, child_type);
	}
	sort_key = std::move(sort_key_p);
}

std::unique_ptr<FunctionData> ListSortBindData::Copy() const {
	return std::make_unique<ListSortBindData>(order_type, null_order, is_grade_up, return_type, child_type, context,
	                                   sort_key->Copy(), default_collation);
}

bool ListSortBindData::Equals(const FunctionData &other_p) const {
	auto &other = other_p.Cast<ListSortBindData>();
	return order_type == other.order_type && null_order == other.null_order && return_type == other.return_type &&
	       child_type == other.child_type && is_grade_up == other.is_grade_up &&
	       Expression::Equals(sort_key, other.sort_key) && default_collation == other.default_collation;
}

void ListSortBindData::Serialize(Serializer &serializer, const optional_ptr<FunctionData> bind_data,
                                 const BoundScalarFunction &) {
	auto &data = bind_data->Cast<ListSortBindData>();
	serializer.WriteProperty(100, "order_type", data.order_type);
	serializer.WriteProperty(101, "null_order", data.null_order);
	serializer.WriteProperty(102, "return_type", data.return_type);
	serializer.WriteProperty(103, "child_type", data.child_type);
	serializer.WriteProperty(104, "is_grade_up", data.is_grade_up);
	serializer.WriteProperty(105, "sort_key", data.sort_key);
	serializer.WritePropertyWithDefault(106, "default_collation", data.default_collation);
}

std::unique_ptr<FunctionData> ListSortBindData::Deserialize(Deserializer &deserializer, BoundScalarFunction &) {
	auto order_type = deserializer.ReadProperty<OrderType>(100, "order_type");
	auto null_order = deserializer.ReadProperty<OrderByNullType>(101, "null_order");
	auto return_type = deserializer.ReadProperty<LogicalType>(102, "return_type");
	auto child_type = deserializer.ReadProperty<LogicalType>(103, "child_type");
	auto is_grade_up = deserializer.ReadProperty<bool>(104, "is_grade_up");
	auto sort_key = deserializer.ReadProperty<std::unique_ptr<Expression>>(105, "sort_key");
	auto default_collation = deserializer.ReadPropertyWithDefault<std::optional<std::string>>(106, "default_collation");
	auto &context = deserializer.Get<ClientContext &>();
	return std::make_unique<ListSortBindData>(order_type, null_order, is_grade_up, return_type, child_type, context,
	                                   std::move(sort_key), std::move(default_collation));
}

ListSortBindData::~ListSortBindData() {
}

struct ListSortLocalState : public FunctionLocalState {
	ListSortLocalState(ExpressionState &state, const ListSortBindData &info)
	    : key_is_element(info.sort_key->GetExpressionClass() == ExpressionClass::BOUND_REF), key_executor(state),
	      key_types {info.sort_key->GetReturnType(), LogicalType::UINTEGER},
	      keys(key_types,
	           std::array {OrderModifiers(info.order_type, info.null_order),
	                       OrderModifiers(OrderType::ASCENDING, OrderByNullType::NULLS_FIRST)},
	           0, irs::KeyColumns::TextOwner::Caller) {
		if (!key_is_element) {
			key_executor.AddExpression(*info.sort_key);
			key_input.InitializeEmpty(info.types);
		}
		key_chunk.Initialize(state.GetAllocator(), key_types, {false, true});
	}

	const bool key_is_element;
	ExpressionExecutor key_executor;
	DataChunk key_input;
	const std::array<LogicalType, 2> key_types;
	DataChunk key_chunk;
	std::vector<Vector> key_vectors;
	irs::KeyColumns keys;
	irs::ScratchVector<sel_t> positions;
	irs::ScratchVector<sel_t> order;
};

static std::unique_ptr<FunctionLocalState>
ListSortInitLocalState(ExpressionState &state, const BoundFunctionExpression &expr, FunctionData *bind_data) {
	return std::make_unique<ListSortLocalState>(state, bind_data->Cast<ListSortBindData>());
}

namespace {

Vector ListSortKeyValues(ListSortLocalState &lstate, const ListSortBindData &info, const Vector &elements,
                         const idx_t count) {
	if (lstate.key_is_element) {
		return Vector::Ref(elements);
	}
	auto &key_input = lstate.key_input;
	key_input.Reset();
	key_input.data[0].Reference(Value(info.types[0]), count_t(count));
	key_input.data[1].Reference(elements);
	key_input.data[2].Reference(Value(info.types[2]), count_t(count));
	key_input.SetCardinalityUnsafe(count);
	Vector values(info.sort_key->GetReturnType(), count);
	lstate.key_executor.ExecuteExpression(key_input, values);
	return values;
}

void CreateListSortKeys(ListSortLocalState &lstate, const ListSortBindData &info, const Vector &child,
                        const idx_t total) {
	auto &key_chunk = lstate.key_chunk;
	lstate.keys.Clear();
	lstate.key_vectors.clear();
	for (idx_t start = 0; start < total; start += STANDARD_VECTOR_SIZE) {
		const auto batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, total - start);
		const SelectionVector batch_sel(lstate.positions.data() + start, batch);
		key_chunk.Reset();
		key_chunk.data[0].Reference(
		    lstate.key_vectors.emplace_back(ListSortKeyValues(lstate, info, Vector(child, batch_sel, batch), batch)));
		auto place = FlatVector::Writer<uint32_t>(key_chunk.data[1], batch);
		for (idx_t i = 0; i < batch; i++) {
			place.WriteValue(UnsafeNumericCast<uint32_t>(start + i));
		}
		key_chunk.SetChildCardinality(batch);
		lstate.keys.Append(key_chunk);
	}
}

} // namespace

static void ListSortFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	D_ASSERT(args.ColumnCount() >= 1 && args.ColumnCount() <= 3);
	auto count = args.size();
	const Vector &input_lists = args.data[0];

	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto &result_validity = FlatVector::ValidityMutable(result);

	if (input_lists.GetType().id() == LogicalTypeId::SQLNULL) {
		result_validity.SetInvalid(0);
		return;
	}

	auto &func_expr = state.expr.Cast<BoundFunctionExpression>();
	auto &info = func_expr.BindInfo()->Cast<ListSortBindData>();
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<ListSortLocalState>();
	auto &child = ListVector::GetChild(input_lists);
	auto list_entries = input_lists.Values<list_entry_t>();

	idx_t total = 0;
	for (idx_t i = 0; i < count; i++) {
		if (auto entry = list_entries[i]; entry.IsValid()) {
			total += entry.GetValue().length;
		}
	}
	const auto positions = irs::RoomFor(lstate.positions, total);
	idx_t list_start = 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = list_entries[i];
		if (!entry.IsValid()) {
			continue;
		}
		const auto &list = entry.GetValue();
		for (idx_t k = 0; k < list.length; k++) {
			positions[list_start + k] = UnsafeNumericCast<sel_t>(list.offset + k);
		}
		list_start += list.length;
	}
	CreateListSortKeys(lstate, info, child, total);

	const auto order = irs::RoomFor(lstate.order, total);
	irs::KeyColumns::Sorter sorter(lstate.keys);
	list_start = 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = list_entries[i];
		if (!entry.IsValid()) {
			continue;
		}
		const auto length = entry.GetValue().length;
		sorter.Sort(list_start, list_start + length, order + list_start);
		list_start += length;
	}

	const auto result_offset = ListVector::GetListSize(result);
	if (info.is_grade_up) {
		ListVector::Reserve(result, result_offset + total);
		auto &result_child = ListVector::GetChildMutable(result);
		auto grades = FlatVector::Writer<int64_t>(result_child, total, result_offset);
		auto result_lists = FlatVector::Writer<list_entry_t>(result, count);
		list_start = 0;
		for (idx_t i = 0; i < count; i++) {
			auto entry = list_entries[i];
			if (!entry.IsValid()) {
				result_lists.WriteNull();
				continue;
			}
			const auto length = entry.GetValue().length;
			for (idx_t k = 0; k < length; k++) {
				grades.WriteValue(UnsafeNumericCast<int64_t>(order[list_start + k] + 1));
			}
			result_lists.WriteValue(list_entry_t(result_offset + list_start, length));
			list_start += length;
		}
		return;
	}

	list_start = 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = list_entries[i];
		if (!entry.IsValid()) {
			continue;
		}
		const auto &list = entry.GetValue();
		for (idx_t k = 0; k < list.length; k++) {
			order[list_start + k] += UnsafeNumericCast<sel_t>(list.offset);
		}
		list_start += list.length;
	}
	ListVector::Append(result, child, SelectionVector(order, total), total);
	auto result_lists = FlatVector::Writer<list_entry_t>(result, count);
	list_start = 0;
	for (idx_t i = 0; i < count; i++) {
		auto entry = list_entries[i];
		if (!entry.IsValid()) {
			result_lists.WriteNull();
			continue;
		}
		const auto length = entry.GetValue().length;
		result_lists.WriteValue(list_entry_t(result_offset + list_start, length));
		list_start += length;
	}
}

static std::unique_ptr<FunctionData> ListSortBind(ClientContext &context, BoundScalarFunction &bound_function,
                                             std::vector<std::unique_ptr<Expression>> &arguments, OrderType &order,
                                             OrderByNullType &null_order) {
	LogicalType child_type;
	if (arguments[0]->GetReturnType() == LogicalTypeId::UNKNOWN) {
		bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
		bound_function.SetReturnType(LogicalType::SQLNULL);
		child_type = bound_function.GetReturnType();
		return std::make_unique<ListSortBindData>(order, null_order, false, bound_function.GetReturnType(), child_type,
		                                   context);
	}

	arguments[0] = BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
	if (arguments[0]->GetReturnType().id() != LogicalTypeId::LIST) {
		throw BinderException("list_sort can only operate on LISTs");
	}
	child_type = ListType::GetChildType(arguments[0]->GetReturnType());

	bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
	bound_function.SetReturnType(arguments[0]->GetReturnType());

	return std::make_unique<ListSortBindData>(order, null_order, false, bound_function.GetReturnType(), child_type, context);
}

template <class T>
static T GetOrder(const Value &order_value) {
	auto order_name = absl::AsciiStrToUpper(order_value.ToString());
	return EnumFromString<T>(order_name);
}

static std::unique_ptr<FunctionData> ListGradeUpBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	D_ASSERT(!arguments.empty() && arguments.size() <= 3);
	auto order = OrderType::ORDER_DEFAULT;
	auto null_order = OrderByNullType::ORDER_DEFAULT;

	// get the sorting order
	if (arguments.size() >= 2) {
		order = GetOrder<OrderType>(input.GetConstant(1));
	}
	// get the null sorting order
	if (arguments.size() == 3) {
		null_order = GetOrder<OrderByNullType>(input.GetConstant(2));
	}
	auto &config = DBConfig::GetConfig(context);
	order = config.ResolveOrder(context, order);
	null_order = config.ResolveNullOrder(context, order, null_order);

	if (arguments[0]->GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		bound_function.GetArguments()[0] = LogicalTypeId::UNKNOWN;
		bound_function.SetReturnType(LogicalType::SQLNULL);
		return std::make_unique<ListSortBindData>(order, null_order, true, bound_function.GetReturnType(),
		                                   bound_function.GetReturnType(), context);
	}

	arguments[0] = BoundCastExpression::AddArrayCastToList(context, std::move(arguments[0]));
	if (arguments[0]->GetReturnType().id() != LogicalTypeId::LIST) {
		throw BinderException("list_grade_up can only operate on LISTs");
	}

	bound_function.GetArguments()[0] = arguments[0]->GetReturnType();
	bound_function.SetReturnType(LogicalType::LIST(LogicalTypeId::BIGINT));
	auto child_type = ListType::GetChildType(arguments[0]->GetReturnType());
	return std::make_unique<ListSortBindData>(order, null_order, true, bound_function.GetReturnType(), child_type, context);
}

static std::unique_ptr<FunctionData> ListNormalSortBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	D_ASSERT(!arguments.empty() && arguments.size() <= 3);
	auto order = OrderType::ORDER_DEFAULT;
	auto null_order = OrderByNullType::ORDER_DEFAULT;

	// get the sorting order
	if (arguments.size() >= 2) {
		order = GetOrder<OrderType>(input.GetConstant(1));
	}
	// get the null sorting order
	if (arguments.size() == 3) {
		null_order = GetOrder<OrderByNullType>(input.GetConstant(2));
	}
	auto &config = DBConfig::GetConfig(context);
	order = config.ResolveOrder(context, order);
	null_order = config.ResolveNullOrder(context, order, null_order);
	return ListSortBind(context, bound_function, arguments, order, null_order);
}

static std::unique_ptr<FunctionData> ListReverseSortBind(BindScalarFunctionInput &input) {
	auto &context = input.GetClientContext();
	auto &bound_function = input.GetBoundFunction();
	auto &arguments = input.GetArguments();
	auto order = OrderType::ORDER_DEFAULT;
	auto null_order = OrderByNullType::ORDER_DEFAULT;

	if (arguments.size() == 2) {
		null_order = GetOrder<OrderByNullType>(input.GetConstant(1));
	}
	auto &config = DBConfig::GetConfig(context);
	order = config.ResolveOrder(context, order);
	switch (order) {
	case OrderType::ASCENDING:
		order = OrderType::DESCENDING;
		break;
	case OrderType::DESCENDING:
		order = OrderType::ASCENDING;
		break;
	default:
		throw InternalException("Unexpected order type in list reverse sort");
	}
	null_order = config.ResolveNullOrder(context, order, null_order);
	return ListSortBind(context, bound_function, arguments, order, null_order);
}

static std::unique_ptr<ParsedExpression> ListSortUnbind(FunctionUnbindInput &input) {
	if (input.children.empty() || !input.expression.BindInfo()) {
		return nullptr;
	}
	auto &data = input.expression.BindInfo()->Cast<ListSortBindData>();
	if (!data.default_collation ||
	    TypeVisitor::Contains(data.child_type, [](const LogicalType &type) { return type.HasAlias(); })) {
		return nullptr;
	}
	auto type = TypeVisitor::VisitReplace(data.child_type, [&](const LogicalType &child) {
		if (child.id() == LogicalTypeId::VARCHAR && StringType::GetCollation(child).empty()) {
			return LogicalType::VARCHAR_COLLATION(data.default_collation->empty() ? "binary" : *data.default_collation);
		}
		return child;
	});
	auto witness = BoundExpressionSQLExporter::Export(BoundConstantExpression(Value(LogicalType::LIST(type))), {});
	if (witness.HasError()) {
		return nullptr;
	}
	std::vector<std::unique_ptr<ParsedExpression>> cast_children;
	cast_children.push_back(std::move(input.children[0]));
	cast_children.push_back(std::move(witness.GetValue()));
	std::vector<std::unique_ptr<ParsedExpression>> children;
	children.push_back(FunctionExpression::Builtin("cast_to_type", std::move(cast_children)));
	children.push_back(ConstantExpression::String(data.order_type == OrderType::ASCENDING ? "ASC" : "DESC"));
	children.push_back(
	    ConstantExpression::String(data.null_order == OrderByNullType::NULLS_FIRST ? "NULLS FIRST" : "NULLS LAST"));
	auto result_type = BoundExpressionSQLExporter::Export(BoundConstantExpression(Value(data.return_type)), {});
	if (result_type.HasError()) {
		return nullptr;
	}
	std::vector<std::unique_ptr<ParsedExpression>> result;
	result.push_back(
	    FunctionExpression::Builtin(data.is_grade_up ? "list_grade_up" : "list_sort", std::move(children)));
	result.push_back(std::move(result_type.GetValue()));
	return FunctionExpression::Builtin("cast_to_type", std::move(result));
}

static void SetListSortCallbacks(ScalarFunction &function) {
	function.SetInitStateCallback(ListSortInitLocalState);
	function.SetUnbindCallback(ListSortUnbind);
	function.SetSerializeCallback(ListSortBindData::Serialize);
	function.SetDeserializeCallback(ListSortBindData::Deserialize);
}

ScalarFunctionSet ListSortFun::GetFunctions() {
	// one parameter: list
	ScalarFunction sort({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListNormalSortBind);
	sort.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::ANY));

	// two parameters: list, order
	ScalarFunction sort_order({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListNormalSortBind);
	sort_order.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
	    .AddParameter("sort_order", LogicalType::VARCHAR);

	// three parameters: list, order, null order
	ScalarFunction sort_orders({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListNormalSortBind);
	sort_orders.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
	    .AddParameter("sort_order", LogicalType::VARCHAR)
	    .AddParameter("null_order", LogicalType::VARCHAR);
	SetListSortCallbacks(sort);
	SetListSortCallbacks(sort_order);
	SetListSortCallbacks(sort_orders);

	ScalarFunctionSet list_sort;
	list_sort.AddFunction(sort);
	list_sort.AddFunction(sort_order);
	list_sort.AddFunction(sort_orders);
	return list_sort;
}

ScalarFunctionSet ListGradeUpFun::GetFunctions() {
	// one parameter: list
	ScalarFunction sort({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListGradeUpBind);
	sort.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::ANY));

	// two parameters: list, order
	ScalarFunction sort_order({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListGradeUpBind);
	sort_order.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
	    .AddParameter("sort_order", LogicalType::VARCHAR);

	// three parameters: list, order, null order
	ScalarFunction sort_orders({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListGradeUpBind);
	sort_orders.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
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
	ScalarFunction sort_reverse({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction, ListReverseSortBind);
	sort_reverse.GetSignature().AddParameter("list", LogicalType::LIST(LogicalType::ANY));

	// two parameters: list, null order
	ScalarFunction sort_reverse_null_order({}, LogicalType::LIST(LogicalType::ANY), ListSortFunction,
	                                       ListReverseSortBind);
	sort_reverse_null_order.GetSignature()
	    .AddParameter("list", LogicalType::LIST(LogicalType::ANY))
	    .AddParameter("null_order", LogicalType::VARCHAR);
	SetListSortCallbacks(sort_reverse);
	SetListSortCallbacks(sort_reverse_null_order);

	ScalarFunctionSet list_reverse_sort;
	list_reverse_sort.AddFunction(sort_reverse);
	list_reverse_sort.AddFunction(sort_reverse_null_order);
	return list_reverse_sort;
}

} // namespace duckdb
