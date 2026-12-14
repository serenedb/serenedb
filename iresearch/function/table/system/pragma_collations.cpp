#include "iresearch/function/table/system_functions.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/collate_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"

namespace duckdb {

struct PragmaCollateData : public GlobalTableFunctionState {
	PragmaCollateData() : offset(0) {
	}

	std::vector<std::string> entries;
	idx_t offset;
};

static std::unique_ptr<FunctionData> PragmaCollateBind(ClientContext &context, TableFunctionBindInput &input,
                                                  std::vector<LogicalType> &return_types, std::vector<Identifier> &names) {
	names.emplace_back("collname");
	return_types.emplace_back(LogicalType::VARCHAR);

	return nullptr;
}

std::unique_ptr<GlobalTableFunctionState> PragmaCollateInit(ClientContext &context, TableFunctionInitInput &input) {
	auto result = std::make_unique<PragmaCollateData>();

	CatalogEntryRetriever retriever(NoCheck, context);
	auto schemas = Catalog::GetAllSchemas(retriever);
	irs::containers::NodeHashSet<std::string> listed;
	for (auto schema : schemas) {
		Catalog::ScanListedEntries(retriever, schema.get(), CatalogType::COLLATION_ENTRY, [&](CatalogEntry &entry) {
			auto &name = entry.name.GetIdentifierName();
			if (listed.insert(name).second) {
				result->entries.push_back(name);
			}
		});
	}
	return std::move(result);
}

static void PragmaCollateFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<PragmaCollateData>();
	if (data.offset >= data.entries.size()) {
		// finished returning values
		return;
	}
	idx_t next = MinValue<idx_t>(data.offset + STANDARD_VECTOR_SIZE, data.entries.size());

	// collname, VARCHAR
	auto &collname = output.data[0];

	for (idx_t i = data.offset; i < next; i++) {
		collname.Append(Value(data.entries[i]));
	}
	data.offset = next;
}

void PragmaCollations::RegisterFunction(BuiltinFunctions &set) {
	TableFunction fn("pragma_collations", {}, PragmaCollateFunction, PragmaCollateBind, PragmaCollateInit);
	fn.required_capability = RoleCapability::Superuser;
	set.AddFunction(fn);
}

} // namespace duckdb
