#include "server/execution/command/discard.hpp"

#include "server/catalog/catalog.hpp"
#include "server/catalog/entry/schema.hpp"
#include "server/catalog/entry/sequence.hpp"
#include "server/execution/command/reset.hpp"
#include "server/execution/command/drop.hpp"
#include "server/session/client_context.hpp"
#include "server/parser/parsed_data/drop_info.hpp"

namespace duckdb {

static void DropTemporaryObjects(ClientContext &context) {
	auto &catalog = Catalog::GetCatalog(context, TEMP_CATALOG);
	std::vector<CatalogType> types {CatalogType::TABLE_ENTRY,       CatalogType::SEQUENCE_ENTRY, CatalogType::MACRO_ENTRY,
	                           CatalogType::TABLE_MACRO_ENTRY, CatalogType::TYPE_ENTRY,     CatalogType::JOB_ENTRY};
	catalog_entry_vector_t entries;
	catalog_entry_map_t<std::vector<DropInfo>> drops;
	catalog.ScanSchemas(context, [&](SchemaCatalogEntry &schema) {
		for (auto type : types) {
			schema.Scan(context, type, [&](CatalogEntry &entry) {
				if (entry.internal) {
					return;
				}
				entries.push_back(entry);
				auto &drop = drops[entry].emplace_back();
				drop.type = entry.type;
				drop.SetQualifiedName(
				    QualifiedName::FromCatalogSchema(catalog.GetName(), entry.ParentSchemaPath(), entry.name));
				drop.cascade = true;
				drop.if_not_found = OnEntryNotFound::RETURN_NULL;
			});
		}
	});
	catalog.DropEntries(context, entries, drops);
}

static void ResetSequences(ClientContext &context) {
	auto &session = SequenceSession::Get(context);
	absl::MutexLock guard(session.lock);
	session.values.clear();
}

SourceResultType PhysicalDiscard::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSourceInput &input) const {
	switch (target) {
	case DiscardTarget::ALL:
		PhysicalDrop::DeallocateAll(context.client);
		PhysicalReset::ResetAll(context.client, SetScope::AUTOMATIC, true);
		DropTemporaryObjects(context.client);
		ResetSequences(context.client);
		break;
	case DiscardTarget::PLANS:
		break;
	case DiscardTarget::SEQUENCES:
		ResetSequences(context.client);
		break;
	case DiscardTarget::TEMP:
		DropTemporaryObjects(context.client);
		break;
	}
	return SourceResultType::FINISHED;
}

} // namespace duckdb
