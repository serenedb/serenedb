#include "iresearch/duckdb.hpp"
#include "iresearch/main/client_context.hpp"

#include <absl/strings/str_cat.h>

#include "iresearch/parser/parsed_data/create_table_function_info.hpp"

#include "iresearch/postgres/postgres_filter_pushdown.hpp"
#include "iresearch/postgres/postgres_scanner.hpp"
#include "iresearch/postgres/postgres_result.hpp"
#include "iresearch/postgres/postgres_utils.hpp"

namespace duckdb {

struct AttachFunctionData : public TableFunctionData {
	bool finished = false;
	std::string source_schema = "public";
	std::string sink_schema = "main";
	std::string suffix = "";
	bool overwrite = false;
	bool filter_pushdown = false;

	std::string dsn = "";
};

static std::unique_ptr<FunctionData> AttachBind(ClientContext &context, TableFunctionBindInput &input,
                                           std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	auto result = std::make_unique<AttachFunctionData>();
	result->dsn = input.inputs[0].GetValue<std::string>();

	for (auto &kv : input.named_parameters) {
		if (kv.first == "source_schema") {
			result->source_schema = StringValue::Get(kv.second);
		} else if (kv.first == "sink_schema") {
			result->sink_schema = StringValue::Get(kv.second);
		} else if (kv.first == "overwrite") {
			result->overwrite = BooleanValue::Get(kv.second);
		} else if (kv.first == "filter_pushdown") {
			result->filter_pushdown = BooleanValue::Get(kv.second);
		}
	}

	return_types.push_back(LogicalType::BOOLEAN);
	names.emplace_back("Success");
	return std::move(result);
}

static void AttachFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = (AttachFunctionData &)*data_p.bind_data;
	if (data.finished) {
		return;
	}

	auto conn = PostgresConnection::Open(data.dsn, data.dsn);
	auto dconn = Connection(context.db->GetDatabase(context));
	const auto source_schema_literal = PostgresUtils::WriteLiteral(data.source_schema);
	auto fetch_table_query = absl::StrCat(R"(
SELECT relname
FROM pg_class JOIN pg_namespace ON pg_class.relnamespace = pg_namespace.oid
JOIN pg_attribute ON pg_class.oid = pg_attribute.attrelid
WHERE relkind = 'r' AND attnum > 0 AND nspname = )",
	                                      source_schema_literal, R"(
GROUP BY relname
ORDER BY relname;
)");
	auto res = conn.Query(context, fetch_table_query);
	const auto dsn_literal = PostgresUtils::WriteLiteral(data.dsn);
	const auto view_prefix =
	    absl::StrCat(data.overwrite ? "CREATE OR REPLACE VIEW " : "CREATE VIEW IF NOT EXISTS ",
	                 data.sink_schema.empty() ? std::string() : PostgresUtils::WriteIdentifier(data.sink_schema),
	                 data.sink_schema.empty() ? "" : ".");
	const std::string_view scan_function = data.filter_pushdown ? "postgres_scan_pushdown" : "postgres_scan";
	for (idx_t row = 0; row < PQntuples(res->res); row++) {
		const auto table_name = res->GetString(row, 0);
		dconn.Query(absl::StrCat(view_prefix, PostgresUtils::WriteIdentifier(table_name), " AS SELECT * FROM ",
		                         scan_function, "(", dsn_literal, ", ", source_schema_literal, ", ",
		                         PostgresUtils::WriteLiteral(table_name), ");"));
	}
	res.reset();

	data.finished = true;
}

static FunctionSignature PostgresAttachSignature() {
	FunctionSignature signature;
	signature.AddParameter("dsn", LogicalType::VARCHAR).WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("overwrite", LogicalType::BOOLEAN)
		    .Add("filter_pushdown", LogicalType::BOOLEAN)
		    .Add("source_schema", LogicalType::VARCHAR)
		    .Add("sink_schema", LogicalType::VARCHAR)
		    .Add("suffix", LogicalType::VARCHAR);
	});
	return signature;
}

PostgresAttachFunction::PostgresAttachFunction()
    : TableFunction("postgres_attach", PostgresAttachSignature(), AttachFunction, AttachBind) {
	required_capability = RoleCapability::Superuser;
}

} // namespace duckdb
