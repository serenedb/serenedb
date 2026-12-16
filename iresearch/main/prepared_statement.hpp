//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/prepared_statement.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/pair.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/query_parameters.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/main/client_config.hpp"
#include "iresearch/common/error_data.hpp"
#include "iresearch/common/case_insensitive_map.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/planner/expression/bound_parameter_data.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

namespace duckdb {
class LogicalOperator;
class ClientContext;
class SQLStatement;

//! The metadata of a prepared statement, as it was prepared
struct PreparedStatementInfo {
	//! The result names of the prepared statement
	vector<Identifier> names;
	//! The result types of the prepared statement
	vector<LogicalType> types;
	//! The type of the statement that was prepared
	StatementType statement_type = StatementType::INVALID_STATEMENT;
	//! The properties of the statement that was prepared
	StatementProperties properties;
	//! The mapping of parameter identifier to parameter index
	identifier_map_t<idx_t> named_param_map;
	//! The expected type of each parameter whose type could be resolved when preparing
	identifier_map_t<LogicalType> parameter_types;
};

//! A handle to a prepared statement that lives in the client context. The statement itself is prepared through
//! `PREPARE <name> AS ...` and executed through `EXECUTE <name>(...)` - this class only holds the name.
class PreparedStatement {
public:
	//! Create a handle to the prepared statement with the given name in the client context
	DUCKDB_API PreparedStatement(const shared_ptr<ClientContext> &context, string name, string query,
	                             PreparedStatementInfo info);
	//! Create a prepared statement that was not successfully prepared
	DUCKDB_API explicit PreparedStatement(ErrorData error);

	DUCKDB_API ~PreparedStatement();

	//! Destroying this object deallocates the prepared statement - so it cannot be copied
	PreparedStatement(const PreparedStatement &) = delete;
	PreparedStatement &operator=(const PreparedStatement &) = delete;

public:
	//! Returns the stored error message
	DUCKDB_API const string &GetError();
	//! Returns the stored error object
	DUCKDB_API ErrorData &GetErrorObject();
	//! Returns whether or not an error occurred
	DUCKDB_API bool HasError() const;
	//! Returns the client context this statement was prepared in - or nullptr if it has been destroyed
	DUCKDB_API shared_ptr<ClientContext> TryGetContext() const;
	//! Returns the name of the prepared statement within the client context
	DUCKDB_API const string &GetName() const;
	//! Returns the query that was prepared
	DUCKDB_API const string &GetQuery() const;
	//! Returns the number of columns in the result
	DUCKDB_API idx_t ColumnCount() const;
	//! Returns the statement type of the underlying prepared statement object
	DUCKDB_API StatementType GetStatementType() const;
	//! Returns the underlying statement properties
	DUCKDB_API const StatementProperties &GetStatementProperties() const;
	//! Returns the result SQL types of the prepared statement
	DUCKDB_API const vector<LogicalType> &GetTypes() const;
	//! Returns the result names of the prepared statement
	DUCKDB_API const vector<Identifier> &GetNames() const;
	//! Returns the mapping of parameter identifier to parameter index
	DUCKDB_API const identifier_map_t<idx_t> &GetNamedParameterMap() const;
	//! Try to get the expected type of the parameter with the given identifier
	DUCKDB_API bool TryGetParameterType(std::string_view identifier, LogicalType &result) const;

	//! Non-blocking. Submits the prepared statement with the given arguments and returns its handle
	template <typename... ARGS>
	unique_ptr<QueryResult> Submit(ARGS... args) {
		vector<Value> values;
		return SubmitRecursive(values, args...);
	}

	//! Non-blocking. Submits the prepared statement with the given values and returns its handle
	DUCKDB_API unique_ptr<QueryResult> Submit(vector<Value> &values, const QueryParameters &query_parameters = {});

	//! Non-blocking. Submits the prepared statement with the given named values and returns its handle
	DUCKDB_API unique_ptr<QueryResult> Submit(identifier_map_t<BoundParameterData> &named_values,
	                                          const QueryParameters &query_parameters = {});

	//! Blocking. Runs the prepared statement with the given values to completion
	DUCKDB_API unique_ptr<QueryResult> Execute(vector<Value> &values, const QueryParameters &query_parameters = {});

	//! Blocking. Runs the prepared statement with the given named and unnamed values to completion
	DUCKDB_API unique_ptr<QueryResult> Execute(identifier_map_t<BoundParameterData> &named_values,
	                                           const QueryParameters &query_parameters = {});

	//! Blocking. Runs the prepared statement with the given arguments to completion
	template <typename... ARGS>
	unique_ptr<QueryResult> Execute(ARGS... args) {
		vector<Value> values;
		return ExecuteRecursive(values, args...);
	}

	template <class PAYLOAD>
	static string ExcessValuesException(const identifier_map_t<idx_t> &parameters,
	                                    const identifier_map_t<PAYLOAD> &values) {
		// Too many values
		vector<std::string_view> excess;
		for (auto &pair : values) {
			auto &name = pair.first;
			if (!parameters.count(name)) {
				excess.push_back(name.GetIdentifierName());
			}
		}
		absl::c_sort(excess);
		return absl::StrCat("Parameter argument/count mismatch, identifiers of the excess parameters: ",
		                    absl::StrJoin(excess, ", "));
	}

	static bool AllowsUserVariableFallback(const Identifier &identifier) {
		auto &name = identifier.GetIdentifierName();
		if (name.empty()) {
			return false;
		}
		return !absl::ascii_isdigit(name[0]);
	}

	template <class PAYLOAD>
	static string MissingValuesException(const identifier_map_t<idx_t> &parameters,
	                                     const identifier_map_t<PAYLOAD> &values, ClientContext *context = nullptr) {
		// Missing values
		vector<pair<idx_t, std::string_view>> missing;
		for (auto &param_pair : parameters) {
			auto &name = param_pair.first;
			if (!values.count(name)) {
				Value variable_value;
				if (context && AllowsUserVariableFallback(name) &&
				    ClientConfig::GetConfig(*context).GetUserVariable(name, variable_value)) {
					continue;
				}
				missing.emplace_back(param_pair.second, name.GetIdentifierName());
			}
		}
		// Report missing parameters in the order they were declared, not hash-map iteration order.
		using MissingValue = pair<idx_t, std::string_view>;
		absl::c_sort(missing, [](const MissingValue &a, const MissingValue &b) { return a.first < b.first; });
		return absl::StrCat("Values were not provided for the following parameters: ",
		                    absl::StrJoin(missing, ", ", [](string *out, const MissingValue &entry) {
			                    absl::StrAppend(out, entry.second);
		                    }));
	}

	template <class PAYLOAD>
	static void VerifyParameters(const identifier_map_t<PAYLOAD> &provided, const identifier_map_t<idx_t> &expected,
	                             ClientContext *context = nullptr) {
		for (auto &pair : provided) {
			if (!expected.count(pair.first)) {
				THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYNTAX_ERROR), ERR_MSG(ExcessValuesException(expected, provided)));
			}
		}
		for (auto &pair : expected) {
			auto &identifier = pair.first;
			if (provided.count(identifier)) {
				continue;
			}
			Value variable_value;
			if (context && AllowsUserVariableFallback(identifier) &&
			    ClientConfig::GetConfig(*context).GetUserVariable(identifier, variable_value)) {
				continue;
			}
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_UNDEFINED_PARAMETER),
			                ERR_MSG(MissingValuesException(expected, provided, context)));
		}
	}

private:
	//! The client context this prepared statement belongs to
	weak_ptr<ClientContext> context;
	//! The name of the prepared statement within the client context
	string name;
	//! The query that is being prepared
	string query;
	//! Whether or not the statement was successfully prepared
	bool success;
	//! The error message (if success = false)
	ErrorData error;
	//! The metadata of the statement, as it was prepared
	PreparedStatementInfo info;

private:
	//! Create the `EXECUTE <name>(...)` statement that runs this prepared statement with the given values
	unique_ptr<SQLStatement> CreateExecuteStatement(const identifier_map_t<BoundParameterData> &named_values) const;

	unique_ptr<QueryResult> SubmitRecursive(vector<Value> &values) {
		return Submit(values);
	}

	template <typename T, typename... ARGS>
	unique_ptr<QueryResult> SubmitRecursive(vector<Value> &values, T value, ARGS... args) {
		values.push_back(Value::CreateValue<T>(value));
		return SubmitRecursive(values, args...);
	}

	unique_ptr<QueryResult> ExecuteRecursive(vector<Value> &values) {
		return Execute(values);
	}

	template <typename T, typename... ARGS>
	unique_ptr<QueryResult> ExecuteRecursive(vector<Value> &values, T value, ARGS... args) {
		values.push_back(Value::CreateValue<T>(value));
		return ExecuteRecursive(values, args...);
	}
};

} // namespace duckdb
