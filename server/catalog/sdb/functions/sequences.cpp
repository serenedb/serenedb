#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "iresearch/function/table/catalog_listing.hpp"

namespace duckdb {
namespace {

struct ListedSequence {
	SchemaCatalogEntry &schema;
	SequenceCatalogEntry &entry;
	SequenceData data;
};

constexpr std::tuple SEQUENCE_COLUMNS {
    Col {"database_name", listed::DATABASE_NAME},
    Col {"database_oid", listed::DATABASE_OID},
    Col {"schema_name", listed::SCHEMA_NAME},
    Col {"schema_oid", listed::SCHEMA_OID},
    Col {"sequence_name", listed::NAME},
    Col {"sequence_oid", listed::OID},
    Col {"comment", listed::COMMENT},
    Col {"tags", listed::TAGS},
    Col {"temporary", listed::TEMPORARY},
    Col {"start_value", [](auto &row) { return row.data.start_value; }},
    Col {"min_value", [](auto &row) { return row.data.min_value; }},
    Col {"max_value", [](auto &row) { return row.data.max_value; }},
    Col {"increment_by", [](auto &row) { return row.data.increment; }},
    Col {"cycle", [](auto &row) { return row.data.cycle; }},
    Col {"last_value", [](auto &row) { return row.data.usage_count == 0 ? std::nullopt : row.data.last_value; }},
    Col {"sql", listed::SQL},
};

ListedRows<ListedSequence> ListSequences(ClientContext &context, TableFunctionInitInput &input) {
	std::vector<ListedSequence> rows;
	for (SchemaCatalogEntry &schema : ListedSchemas(context, input, {CatalogType::SEQUENCE_ENTRY})) {
		ScanListed<SequenceCatalogEntry>(context, schema, [&](SequenceCatalogEntry &sequence) {
			rows.emplace_back(schema, sequence, sequence.GetData());
		});
	}
	return rows;
}

} // namespace

void DuckDBSequencesFun::RegisterFunction(BuiltinFunctions &set) {
	set.AddFunction(CatalogListing<SEQUENCE_COLUMNS, ListSequences>("sdb_sequences"));
}

} // namespace duckdb
