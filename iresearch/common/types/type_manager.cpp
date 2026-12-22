#include "iresearch/common/types/type_manager.hpp"
#include "iresearch/function/cast/cast_function_set.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/main/config.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {

CastFunctionSet &TypeManager::GetCastFunctions() {
	return *cast_functions;
}

const CastFunctionSet &TypeManager::GetCastFunctions() const {
	return *cast_functions;
}

static LogicalType TransformStringToUnboundType(std::string_view str, ClientContext &context) {
	if (absl::EqualsIgnoreCase(str, "null")) {
		return LogicalType::SQLNULL;
	}
	ColumnList column_list;
	try {
		column_list = Parser(context).ParseColumnList(absl::StrCat("dummy ", str));
	} catch (const std::runtime_error &e) {
		const std::vector<std::string> suggested_types {"BIGINT",
		                                      "INT8",
		                                      "LONG",
		                                      "BIT",
		                                      "BITSTRING",
		                                      "BLOB",
		                                      "BYTEA",
		                                      "BINARY,",
		                                      "VARBINARY",
		                                      "BOOLEAN",
		                                      "BOOL",
		                                      "LOGICAL",
		                                      "DATE",
		                                      "DECIMAL(prec, scale)",
		                                      "DOUBLE",
		                                      "FLOAT8",
		                                      "FLOAT",
		                                      "FLOAT4",
		                                      "REAL",
		                                      "HUGEINT",
		                                      "INTEGER",
		                                      "INT4",
		                                      "INT",
		                                      "SIGNED",
		                                      "INTERVAL",
		                                      "SMALLINT",
		                                      "INT2",
		                                      "SHORT",
		                                      "TIME",
		                                      "TIMESTAMPTZ",
		                                      "TIMESTAMP",
		                                      "DATETIME",
		                                      "TINYINT",
		                                      "INT1",
		                                      "UBIGINT",
		                                      "UHUGEINT",
		                                      "UINTEGER",
		                                      "USMALLINT",
		                                      "UTINYINT",
		                                      "UUID",
		                                      "VARCHAR",
		                                      "CHAR",
		                                      "BPCHAR",
		                                      "TEXT",
		                                      "STRING",
		                                      "MAP(INTEGER, VARCHAR)",
		                                      "UNION(num INTEGER, text VARCHAR)"};
		const auto suggestions = absl::StrJoin(StringUtil::TopNJaroWinkler(suggested_types, str), "",
		                                       [](std::string *out, const std::string &suggestion) {
			                                       absl::StrAppend(out, "* ", suggestion, "\n");
		                                       });
		throw InvalidInputException(absl::StrCat(
		    "Value \"", str, "\" can not be converted to a valid type.\nPossible examples as suggestions: \n", suggestions));
	}
	return column_list.GetColumn(LogicalIndex(0)).Type();
}

LogicalType TypeManager::ParseLogicalType(std::string_view type_str, ClientContext &context) {
	auto type = TransformStringToUnboundType(type_str, context);
	if (type.IsUnbound()) {
		if (!context.transaction.HasActiveTransaction()) {
			throw InternalException(
			    "Context does not have a transaction active, try running ClientContext::BindLogicalType instead");
		}
		auto binder = Binder::CreateBinder(context, nullptr);
		binder->BindLogicalType(type);
	}
	return type;
}

TypeManager &TypeManager::Get(ClientContext &context) {
	return DBConfig::GetConfig(context).GetTypeManager();
}

TypeManager::TypeManager() {
	cast_functions = std::make_unique<CastFunctionSet>();
}

TypeManager::~TypeManager() {
}

CastFunctionSet &CastFunctionSet::Get(ClientContext &context) {
	return DBConfig::GetConfig(context).GetCastFunctions();
}

const CastFunctionSet &CastFunctionSet::Get(const ClientContext &context) {
	return DBConfig::GetConfig(context).GetCastFunctions();
}

CastFunctionSet &CastFunctionSet::Get(DatabaseInstance &db) {
	return DBConfig::GetConfig(db).GetCastFunctions();
}

int64_t CastFunctionSet::ImplicitCastCost(ClientContext &context, const LogicalType &source,
                                          const LogicalType &target) {
	return CastFunctionSet::Get(context).ImplicitCastCost(source, target);
}

int64_t CastFunctionSet::ImplicitCastCost(DatabaseInstance &db, const LogicalType &source, const LogicalType &target) {
	return CastFunctionSet::Get(db).ImplicitCastCost(source, target);
}

GetCastFunctionInput::GetCastFunctionInput(ClientContext &context)
    : GetCastFunctionInput(context, BufferAllocator::Get(context)) {
}

bool VectorOperations::TryCast(ClientContext &context, Vector &source, Vector &result, idx_t count,
                               std::string *error_message, bool strict, const bool nullify_parent) {
	GetCastFunctionInput input(context);
	return TryCast(CastFunctionSet::Get(context), input, source, result, count, error_message, strict, nullify_parent);
}

void VectorOperations::Cast(ClientContext &context, Vector &source, Vector &result, idx_t count, bool strict) {
	TryCast(context, source, result, count, nullptr, strict);
}

std::optional<Value> Value::TryCastAs(ClientContext &context, const LogicalType &target_type,
                                      std::string *error_message, bool strict) const {
	GetCastFunctionInput input(context);
	return TryCastAs(CastFunctionSet::Get(context), input, target_type, error_message, strict);
}

Value Value::CastAs(ClientContext &context, const LogicalType &target_type, bool strict) const {
	GetCastFunctionInput input(context);
	return CastAs(CastFunctionSet::Get(context), input, target_type, strict);
}

bool LogicalType::TryGetMaxLogicalType(ClientContext &context, const LogicalType &left, const LogicalType &right,
                                       LogicalType &result) {
	return TryGetMaxLogicalType(CastFunctionSet::Get(context), left, right, result);
}

LogicalType LogicalType::ForceMaxLogicalType(ClientContext &context, const LogicalType &left,
                                             const LogicalType &right) {
	return ForceMaxLogicalType(CastFunctionSet::Get(context), left, right);
}

LogicalType LogicalType::MaxLogicalType(ClientContext &context, const LogicalType &left, const LogicalType &right) {
	LogicalType result;
	if (!TryGetMaxLogicalType(context, left, right, result)) {
		throw NotImplementedException("Cannot combine types %s and %s - an explicit cast is required", left.ToString(),
		                              right.ToString());
	}
	return result;
}

} // namespace duckdb
