#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/default/default_schemas.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/common/algorithm.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parsed_data/create_schema_info.hpp"
#include "iresearch/catalog/catalog_entry_retriever.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/utils/string_distance.hpp"

namespace duckdb {

SchemaCatalogEntry::SchemaCatalogEntry(Catalog &catalog, CreateSchemaInfo &info,
                                       optional_ptr<SchemaCatalogEntry> parent_schema,
                                       std::shared_ptr<SchemaInfo> schema_info_p)
    : InCatalogEntry(CatalogType::SCHEMA_ENTRY, catalog, info.SchemaName(), info.oid),
      schema_info(std::move(schema_info_p)) {
	this->internal = info.internal;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	if (!schema_info) {
		schema_info = std::make_shared<SchemaInfo>(oid, name, parent_schema ? parent_schema->GetSchemaInfo() : nullptr);
	}
}

SchemaCatalogEntry::~SchemaCatalogEntry() {
	schema_info->versions->Forget(*this);
}

CatalogTransaction SchemaCatalogEntry::GetCatalogTransaction(ClientContext &context) {
	return CatalogTransaction(catalog, context);
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::CreateIndex(CatalogTransaction transaction, CreateIndexInfo &info,
                                                           CatalogEntry &relation) {
	if (relation.type != CatalogType::TABLE_ENTRY) {
		throw NotImplementedException("CREATE INDEX on a %s is not supported", CatalogTypeToString(relation.type));
	}
	return CreateIndex(transaction, info, relation.Cast<TableCatalogEntry>());
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::CreateIndex(ClientContext &context, CreateIndexInfo &info,
                                                           CatalogEntry &relation) {
	return CreateIndex(GetCatalogTransaction(context), info, relation);
}

SimilarCatalogEntry SchemaCatalogEntry::GetSimilarEntry(CatalogTransaction transaction,
                                                        const EntryLookupInfo &lookup_info, double cutoff) {
	std::vector<std::reference_wrapper<CatalogEntry>> entries;
	Scan(transaction, lookup_info.GetCatalogType(), [&](CatalogEntry &entry) { entries.push_back(entry); });
	SimilarCatalogEntry result;
	for (auto &entry_ref : entries) {
		auto &entry = entry_ref.get();
		const double similarity = irs::JaroSimilarity(irs::JaroMetric::JaroWinkler, irs::TextUnit::Character,
		                                              entry.name.GetIdentifierName(), lookup_info.GetEntryName(), cutoff);
		if (similarity < cutoff || similarity <= result.score ||
		    (transaction.context && !CatalogEntryRetriever(*transaction.context).Shows(entry))) {
			continue;
		}
		cutoff = similarity;
		result.score = similarity;
		result.name = Identifier(entry.name.GetIdentifierName());
	}
	return result;
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::GetEntry(CatalogTransaction transaction, CatalogType type,
                                                        const Identifier &name) {
	EntryLookupInfo lookup_info(type, QualifiedName(name));
	return LookupEntry(transaction, lookup_info);
}

optional_ptr<CatalogEntry> SchemaCatalogEntry::GetNameHolder(CatalogTransaction transaction, CatalogType type,
                                                             const Identifier &name) {
	auto entry = GetEntry(transaction, type, name);
	if (entry || ParentCatalog().Compatibility() != SqlCompatibility::POSTGRES) {
		return entry;
	}
	for (const auto relation : {CatalogType::TABLE_ENTRY, CatalogType::INDEX_ENTRY, CatalogType::SEQUENCE_ENTRY}) {
		if (relation != type) {
			entry = GetEntry(transaction, relation, name);
			if (entry) {
				return entry;
			}
		}
	}
	return nullptr;
}

std::vector<Identifier> SchemaCatalogEntry::GetSchemaPath() const {
	auto path = GetParentSchemaPath();
	path.push_back(name);
	return path;
}

std::vector<Identifier> SchemaCatalogEntry::GetParentSchemaPath() const {
	return schema_info->parent ? schema_info->parent->Path() : std::vector<Identifier>();
}

std::vector<Identifier> SchemaCatalogEntry::GetParentSchemaPath(CatalogTransaction transaction) const {
	return schema_info->parent ? schema_info->parent->Path(transaction.view) : std::vector<Identifier>();
}

QualifiedName SchemaCatalogEntry::GetQualifiedName(const Identifier &entry_name) const {
	return Qualify(GetSchemaPath(), entry_name);
}

std::string SchemaCatalogEntry::GetSchemaName() const {
	return QualifiedName::FromPath(GetSchemaPath()).ToString();
}

void SchemaCatalogEntry::Scan(CatalogTransaction transaction, CatalogType type,
                              const std::function<void(CatalogEntry &)> &callback) {
	Scan(transaction.GetContext(), type, callback);
}

template <class SCAN>
static void ScanSchemaTreeInternal(SchemaCatalogEntry &root, SCAN scan,
                                   const std::function<void(SchemaCatalogEntry &)> &callback) {
	std::vector<std::reference_wrapper<SchemaCatalogEntry>> pending;
	pending.emplace_back(root);
	while (!pending.empty()) {
		auto &schema = pending.back().get();
		pending.pop_back();
		callback(schema);
		auto child_start = pending.size();
		scan(schema, [&](CatalogEntry &entry) { pending.emplace_back(entry.Cast<SchemaCatalogEntry>()); });
		std::reverse(pending.begin() + NumericCast<int64_t>(child_start), pending.end());
	}
}

void SchemaCatalogEntry::ScanSchemaTree(CatalogTransaction transaction,
                                        const std::function<void(SchemaCatalogEntry &)> &callback) {
	ScanSchemaTreeInternal(
	    *this,
	    [&](SchemaCatalogEntry &schema, const std::function<void(CatalogEntry &)> &visit) {
		    schema.Scan(transaction, CatalogType::SCHEMA_ENTRY, visit);
	    },
	    callback);
}

void SchemaCatalogEntry::ScanSchemaTree(const std::function<void(SchemaCatalogEntry &)> &callback) {
	ScanSchemaTreeInternal(
	    *this,
	    [](SchemaCatalogEntry &schema, const std::function<void(CatalogEntry &)> &visit) {
		    schema.Scan(CatalogType::SCHEMA_ENTRY, visit);
	    },
	    callback);
}

std::unique_ptr<CreateInfo> SchemaCatalogEntry::GetInfo() const {
	auto result = std::make_unique<CreateSchemaInfo>();
	result->SetQualifiedName(schema_info->parent ? GetQualifiedName(Identifier())
	                                             : QualifiedName({name}, Identifier()));
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	return std::move(result);
}

std::string SchemaCatalogEntry::ToSQL() const {
	auto create_schema_info = GetInfo();
	create_schema_info->StripCatalogQualification();
	return create_schema_info->ToString();
}

} // namespace duckdb
