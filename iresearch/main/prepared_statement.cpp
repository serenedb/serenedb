#include "iresearch/main/prepared_statement.hpp"
#include <absl/strings/str_cat.h>
#include "iresearch/common/exception.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/statement/execute_statement.hpp"

namespace duckdb {

PreparedStatement::PreparedStatement(const std::shared_ptr<ClientContext> &context_p, std::string name_p, std::string query_p,
                                     PreparedStatementInfo info_p)
    : context(context_p), name(std::move(name_p)), query(std::move(query_p)), success(true), info(std::move(info_p)) {
	D_ASSERT(!context.expired());
}

PreparedStatement::PreparedStatement(ErrorData error) : success(false), error(std::move(error)) {
}

PreparedStatement::~PreparedStatement() {
	auto client_context = context.lock();
	if (!client_context) {
		// the client context is gone - the prepared statement has been deallocated together with it
		return;
	}
	client_context->RemovePreparedStatement(name);
}

const std::string &PreparedStatement::GetError() {
	D_ASSERT(HasError());
	return error.Message();
}

ErrorData &PreparedStatement::GetErrorObject() {
	return error;
}

bool PreparedStatement::HasError() const {
	return !success;
}

std::shared_ptr<ClientContext> PreparedStatement::TryGetContext() const {
	return context.lock();
}

const std::string &PreparedStatement::GetName() const {
	return name;
}

const std::string &PreparedStatement::GetQuery() const {
	return query;
}

idx_t PreparedStatement::ColumnCount() const {
	return info.types.size();
}

StatementType PreparedStatement::GetStatementType() const {
	return info.statement_type;
}

const StatementProperties &PreparedStatement::GetStatementProperties() const {
	return info.properties;
}

const std::vector<LogicalType> &PreparedStatement::GetTypes() const {
	return info.types;
}

const std::vector<Identifier> &PreparedStatement::GetNames() const {
	return info.names;
}

const identifier_map_t<idx_t> &PreparedStatement::GetNamedParameterMap() const {
	return info.named_param_map;
}

bool PreparedStatement::TryGetParameterType(std::string_view identifier, LogicalType &result) const {
	auto entry = info.parameter_types.find(identifier);
	if (entry == info.parameter_types.end()) {
		return false;
	}
	result = entry->second;
	return true;
}

std::unique_ptr<SQLStatement>
PreparedStatement::CreateExecuteStatement(const identifier_map_t<BoundParameterData> &named_values) const {
	auto execute = std::make_unique<ExecuteStatement>();
	execute->name = Identifier(name);
	// report the query that was prepared - not the generated EXECUTE - in errors and profiling output
	execute->query = query;
	execute->stmt_location = QueryLocation(0, query.size());
	// the values are already typed - pass them in pre-bound instead of as SQL literals
	execute->bound_values = named_values;
	return std::move(execute);
}

std::unique_ptr<QueryResult> PreparedStatement::Execute(identifier_map_t<BoundParameterData> &named_values,
                                                   const QueryParameters &query_parameters) {
	if (!success) {
		return std::make_unique<QueryResult>(ERROR_DATA(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                                         ERR_MSG("Attempting to execute an unsuccessfully prepared statement!")));
	}
	auto client_context = context.lock();
	if (!client_context) {
		return std::make_unique<QueryResult>(
		    ERROR_DATA(ERR_CODE(ERRCODE_CONNECTION_DOES_NOT_EXIST),
		               ERR_MSG("Attempting to execute a prepared statement after its connection was closed!")));
	}
	return client_context->RunInternalStatement(CreateExecuteStatement(named_values), query_parameters);
}

std::unique_ptr<QueryResult> PreparedStatement::Execute(std::vector<Value> &values, const QueryParameters &query_parameters) {
	identifier_map_t<BoundParameterData> named_values;
	for (idx_t i = 0; i < values.size(); i++) {
		named_values[Identifier(absl::StrCat(i + 1))] = BoundParameterData(values[i]);
	}
	return Execute(named_values, query_parameters);
}

std::unique_ptr<QueryResult> PreparedStatement::Submit(std::vector<Value> &values, const QueryParameters &query_parameters) {
	identifier_map_t<BoundParameterData> named_values;
	for (idx_t i = 0; i < values.size(); i++) {
		auto &val = values[i];
		named_values[Identifier(absl::StrCat(i + 1))] = BoundParameterData(val);
	}
	return Submit(named_values, query_parameters);
}

std::unique_ptr<QueryResult> PreparedStatement::Submit(identifier_map_t<BoundParameterData> &named_values,
                                                  const QueryParameters &query_parameters) {
	if (!success) {
		return std::make_unique<QueryResult>(ERROR_DATA(ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
		                                         ERR_MSG("Attempting to execute an unsuccessfully prepared statement!")));
	}
	auto client_context = context.lock();
	if (!client_context) {
		return std::make_unique<QueryResult>(
		    ERROR_DATA(ERR_CODE(ERRCODE_CONNECTION_DOES_NOT_EXIST),
		               ERR_MSG("Attempting to execute a prepared statement after its connection was closed!")));
	}
	return client_context->SubmitInternalStatement(CreateExecuteStatement(named_values), query_parameters);
}

} // namespace duckdb
