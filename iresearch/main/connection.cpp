#include "iresearch/main/connection.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/common/types/column/column_data_collection.hpp"
#include "iresearch/function/table/read_csv.hpp"
#include "iresearch/main/appender.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/connection_manager.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/query_profiler.hpp"
#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/parser/parser.hpp"
#include "iresearch/planner/logical_operator.hpp"
#include "iresearch/main/statement_iterator.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

namespace duckdb {

static std::shared_ptr<ClientContext> CreateClientContext(DatabaseInstance &database) {
	if (auto create_client_context = DBConfig::GetConfig(database).create_client_context) {
		return create_client_context(database);
	}
	return std::make_shared<ClientContext>(database.shared_from_this());
}

Connection::Connection(DatabaseInstance &database) : Connection(CreateClientContext(database)) {
}

Connection::Connection(std::shared_ptr<ClientContext> context_p) : context(std::move(context_p)) {
	auto &connection_manager = ConnectionManager::Get(*context->db);
	connection_manager.AssignConnectionId(*this);
	connection_manager.AddConnection(*context);
}

Connection::Connection(DuckDB &database) : Connection(*database.instance) {
}

Connection::Connection(Connection &&other) noexcept {
	std::swap(context, other.context);
	std::swap(connection_id, other.connection_id);
}

Connection::~Connection() {
	if (!context) {
		return;
	}
	ConnectionManager::Get(*context->db).RemoveConnection(*context);
}

void Connection::Interrupt() {
	context->Interrupt();
}

std::unique_ptr<QueryResult> Connection::Query(std::string_view query) {
	return context->Query(query, QueryParameters());
}

std::unique_ptr<QueryResult> Connection::Query(std::unique_ptr<SQLStatement> statement, std::shared_ptr<ResultFormat> format) {
	return context->Query(std::move(statement), std::move(format));
}

std::unique_ptr<QueryResult> Connection::Submit(std::string_view query, const QueryParameters &query_parameters) {
	return context->Submit(query, query_parameters);
}

std::unique_ptr<QueryResult> Connection::Submit(std::unique_ptr<SQLStatement> statement,
                                           const QueryParameters &query_parameters) {
	return context->Submit(std::move(statement), query_parameters);
}

static identifier_map_t<BoundParameterData> ConvertParamListToMap(std::vector<Value> &param_list) {
	identifier_map_t<BoundParameterData> named_values;
	for (idx_t i = 0; i < param_list.size(); i++) {
		auto &val = param_list[i];
		named_values[Identifier(absl::StrCat(i + 1))] = BoundParameterData(val);
	}
	return named_values;
}

std::unique_ptr<PreparedStatement>
Connection::Prepare(std::string_view query,
                    optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints) {
	return context->Prepare(query, parameter_type_hints);
}

std::unique_ptr<PreparedStatement>
Connection::Prepare(std::unique_ptr<SQLStatement> statement,
                    optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints,
                    optional_ptr<const Identifier> name) {
	return context->Prepare(std::move(statement), parameter_type_hints, name);
}

std::unique_ptr<QueryResult> Connection::QueryParamsRecursive(std::string_view query, std::vector<Value> &values) {
	auto named_params = ConvertParamListToMap(values);
	QueryParameters parameters;
	parameters.statement_args = named_params;
	parameters.result_eagerness = ResultEagerness::FORCED;
	return context->Query(query, parameters);
}

std::unique_ptr<TableDescription> Connection::TableInfo(const Identifier &database_name, const Identifier &schema_name,
                                                   const Identifier &table_name) {
	return context->TableInfo(database_name, schema_name, table_name);
}

std::unique_ptr<TableDescription> Connection::TableInfo(const Identifier &table_name) {
	return TableInfo(Identifier::InvalidCatalog(), Identifier::DefaultSchema(), table_name);
}

std::vector<std::unique_ptr<SQLStatement>> Connection::ExtractStatements(std::string_view query,
                                                               std::vector<idx_t> *raw_statement_ends, bool wrap_multi) {
	// Eager convenience over the lazy ClientContext::ExtractStatements iterator: drain the
	// engine-facing statements into a vector.
	auto &client_context = *context;
	auto iterator = client_context.IterateStatements(query, wrap_multi);
	std::vector<std::unique_ptr<SQLStatement>> result;
	while (iterator.Peek()) {
		if (auto statement = iterator.GetStatement()) {
			result.push_back(std::move(statement));
		}
		if (raw_statement_ends && iterator.PeelDone()) {
			raw_statement_ends->push_back(result.size());
		}
	}
	return result;
}

std::unique_ptr<LogicalOperator> Connection::ExtractPlan(std::string_view query) {
	return context->ExtractPlan(query);
}

void Connection::BeginTransaction() {
	TransactionInfo info(TransactionType::BEGIN_TRANSACTION);
	context->RunTransactionStatement(info);
}

void Connection::Commit() {
	TransactionInfo info(TransactionType::COMMIT);
	context->RunTransactionStatement(info);
}

void Connection::Rollback() {
	TransactionInfo info(TransactionType::ROLLBACK);
	context->RunTransactionStatement(info);
}

} // namespace duckdb
