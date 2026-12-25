//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/main/connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <type_traits>

#include "iresearch/main/profiler/profiler_print_format.hpp"
#include "iresearch/common/serializer/buffered_file_writer.hpp"
#include "iresearch/common/winapi.hpp"
#include "iresearch/main/prepared_statement.hpp"
#include "iresearch/main/query_result.hpp"
#include "iresearch/main/query_result_stream.hpp"
#include "iresearch/main/table_description.hpp"
#include "iresearch/parser/sql_statement.hpp"

namespace duckdb {

class ColumnDataCollection;
class ClientContext;

class DatabaseInstance;
class DuckDB;
class LogicalOperator;
class ResultFormat;
class SelectStatement;
struct CSVReaderOptions;
struct TableFunctionInfo;

typedef void (*warning_callback_t)(std::string);

//! A connection to a database. This represents a (client) connection that can
//! be used to query the database.
class Connection {
public:
	DUCKDB_API explicit Connection(DuckDB &database);
	DUCKDB_API explicit Connection(DatabaseInstance &database);
	DUCKDB_API explicit Connection(std::shared_ptr<ClientContext> context);
	// disable copy constructors
	Connection(const Connection &other) = delete;
	Connection &operator=(const Connection &) = delete;
	//! enable move constructors
	DUCKDB_API Connection(Connection &&other) noexcept;
	DUCKDB_API ~Connection();

	std::shared_ptr<ClientContext> context;

public:
	//! Interrupts the current query. Async-signal-safe
	DUCKDB_API void Interrupt();

	//! Blocking. Runs the query to completion and returns its handle. The result is retained: it can be read
	//! repeatedly and at random.
	DUCKDB_API std::unique_ptr<QueryResult> Query(std::string_view query);
	DUCKDB_API std::unique_ptr<QueryResult> Query(std::unique_ptr<SQLStatement> statement,
	                                         std::shared_ptr<ResultFormat> format = nullptr);
	// prepared statements
	template <typename... ARGS>
	std::unique_ptr<QueryResult> Query(std::string_view query, ARGS... args) {
		std::vector<Value> values;
		return QueryParamsRecursive(query, values, args...);
	}
	//! Overload resolution otherwise prefers the prepared-statement template above for a derived format pointer
	template <class FORMAT, typename std::enable_if<std::is_base_of<ResultFormat, FORMAT>::value, int>::type = 0>
	std::unique_ptr<QueryResult> Query(std::string_view query, std::shared_ptr<FORMAT> format) {
		return Query(query, std::shared_ptr<ResultFormat>(std::move(format)));
	}

	//! Non-blocking. Submits the query and returns its handle. The engine runs it iff threads - external_threads > 0,
	//! but produces no data until the caller either calls a materializing method on the handle or opens a
	//! QueryResultStream on it. The query may only contain a single statement.
	DUCKDB_API std::unique_ptr<QueryResult> Submit(std::string_view query, const QueryParameters &query_parameters = {});
	//! Non-blocking. As above, for a parsed statement and for bound parameter values
	DUCKDB_API std::unique_ptr<QueryResult> Submit(std::unique_ptr<SQLStatement> statement,
	                                          const QueryParameters &query_parameters = {});

	//! Prepare the specified query, returning a prepared statement object.
	//! Optional `parameter_type_hints` pins per-parameter bind types
	//! (e.g. PG protocol Parse OIDs). See ClientContext::Prepare for semantics.
	DUCKDB_API std::unique_ptr<PreparedStatement>
	Prepare(std::string_view query,
	        optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr);
	//! Prepare the specified statement, returning a prepared statement object
	DUCKDB_API std::unique_ptr<PreparedStatement>
	Prepare(std::unique_ptr<SQLStatement> statement,
	        optional_ptr<const case_insensitive_map_t<LogicalType>> parameter_type_hints = nullptr,
	        optional_ptr<const Identifier> name = nullptr);

	//! Get the table info of a specific table, or nullptr if it cannot be found.
	DUCKDB_API std::unique_ptr<TableDescription> TableInfo(const Identifier &database_name, const Identifier &schema_name,
	                                                  const Identifier &table_name);
	//! Get the table info of a specific table, or nullptr if it cannot be found. Uses INVALID_CATALOG and
	//! DEFAULT_SCHEMA.
	DUCKDB_API std::unique_ptr<TableDescription> TableInfo(const Identifier &table_name);

	//! Extract a set of SQL statements from a specific query
	DUCKDB_API std::vector<std::unique_ptr<SQLStatement>>
	ExtractStatements(std::string_view query, std::vector<idx_t> *raw_statement_ends = nullptr, bool wrap_multi = true);
	//! Extract the logical plan that corresponds to a query
	DUCKDB_API std::unique_ptr<LogicalOperator> ExtractPlan(std::string_view query);

	DUCKDB_API void BeginTransaction();
	DUCKDB_API void Commit();
	DUCKDB_API void Rollback();

protected:
	//! Identified used to uniquely identify connections to the database.
	connection_t connection_id;

private:
	std::unique_ptr<QueryResult> QueryParamsRecursive(std::string_view query, std::vector<Value> &values);

	template <typename T, typename... ARGS>
	std::unique_ptr<QueryResult> QueryParamsRecursive(std::string_view query, std::vector<Value> &values, T value, ARGS... args) {
		values.push_back(Value::CreateValue<T>(value));
		return QueryParamsRecursive(query, values, args...);
	}
};

} // namespace duckdb
