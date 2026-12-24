#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/parsed_data/extra_drop_info.hpp"
#include "iresearch/parser/tableref/basetableref.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDropStatement(PEGTransformer &transformer,
                                                                       std::unique_ptr<DropStatement> drop_entries,
                                                                       const std::optional<bool> &drop_behavior) {
	if (drop_behavior) {
		if (drop_entries->info->type == CatalogType::SECRET_ENTRY) {
			throw ParserException("CASCADE and RESTRICT are not supported for DROP SECRET");
		}
		drop_entries->info->cascade = *drop_behavior;
	}
	return std::move(drop_entries);
}

std::unique_ptr<DropStatement> PEGTransformerFactory::MakeDropStatement(std::unique_ptr<DropInfo> info,
                                                                   std::vector<QualifiedName> names) {
	for (auto &name : names) {
		info->objects.push_back(ObjectReference {std::move(name)});
	}
	auto result = std::make_unique<DropStatement>();
	result->info = std::move(info);
	return result;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropTable(PEGTransformer &transformer,
                                                                    const CatalogType &table_or_view,
                                                                    const std::optional<bool> &if_exists,
                                                                    std::vector<std::unique_ptr<BaseTableRef>> base_table_name) {
	auto info = std::make_unique<DropInfo>();
	info->type = table_or_view;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	std::vector<QualifiedName> names;
	for (auto &base_table : base_table_name) {
		names.push_back(base_table->GetQualifiedName());
	}
	return MakeDropStatement(std::move(info), std::move(names));
}

CatalogType PEGTransformerFactory::TransformMaterializedViewEntry(PEGTransformer &transformer) {
	throw NotImplementedException("Cannot drop MATERIALIZED VIEW yet");
}

bool PEGTransformerFactory::TransformFunctionTypeMacroKeyword(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformFunctionTypeFunction(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformFunctionTypeProcedure(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformFunctionTypeRoutine(PEGTransformer &transformer) {
	return false;
}

std::unique_ptr<DropStatement>
PEGTransformerFactory::TransformDropTableFunction(PEGTransformer &transformer, const CatalogType &comment_macro_table,
                                                  const std::optional<bool> &if_exists,
                                                  const std::vector<QualifiedName> &qualified_name) {
	auto info = std::make_unique<DropInfo>();
	info->type = comment_macro_table;
	info->is_macro = true;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return MakeDropStatement(std::move(info), qualified_name);
}

// DropFunction <- FunctionTypeMacro IfExists? List(DropFunctionItem)
std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropFunction(PEGTransformer &transformer,
                                                                       ParseResult &parse_result) {
	auto &list_pr = parse_result.Cast<ListParseResult>();
	auto result = std::make_unique<DropStatement>();
	auto &info = *result->info;
	info.type = CatalogType::MACRO_ENTRY;
	// FunctionTypeMacro forwards a bool meaning is_procedure (PROCEDURE vs FUNCTION/MACRO).
	auto &kind = list_pr.Child<ListParseResult>(0);
	info.is_procedure = transformer.Transform<bool>(kind);
	const auto &keyword = kind.Child<ChoiceParseResult>(0).GetResult().Name();
	info.is_macro = keyword == "FunctionTypeMacroKeyword";
	info.is_routine = keyword == "FunctionTypeRoutine";
	info.if_not_found = list_pr.Child<OptionalParseResult>(1).HasResult() ? OnEntryNotFound::RETURN_NULL
	                                                                      : OnEntryNotFound::THROW_EXCEPTION;
	for (auto &item : ExtractParseResultsFromList(list_pr.Child<ListParseResult>(2))) {
		auto &item_pr = item.get().Cast<ListParseResult>();
		ObjectReference function {transformer.Transform<QualifiedName>(item_pr.Child<ListParseResult>(0))};
		function.has_func_args = TransformFunctionArgumentTypes(transformer, item_pr.Child<OptionalParseResult>(1),
		                                                        function.func_parameters);
		info.objects.push_back(std::move(function));
	}
	return result;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropSchema(PEGTransformer &transformer,
                                                                     const std::optional<bool> &if_exists,
                                                                     const std::vector<QualifiedName> &qualified_name) {
	auto info = std::make_unique<DropInfo>();
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->type = CatalogType::SCHEMA_ENTRY;
	return MakeDropStatement(std::move(info), qualified_name);
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropIndex(PEGTransformer &transformer,
                                                                    const std::optional<bool> &if_exists,
                                                                    const std::vector<QualifiedName> &qualified_index_name) {
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::INDEX_ENTRY;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return MakeDropStatement(std::move(info), qualified_index_name);
}

QualifiedName PEGTransformerFactory::TransformQualifiedIndexNameString(PEGTransformer &transformer,
                                                                       const Identifier &index_name) {
	QualifiedName result(index_name);
	return result;
}

QualifiedName PEGTransformerFactory::TransformSchemaReservedIndex(PEGTransformer &transformer,
                                                                  const Identifier &schema_qualification,
                                                                  const Identifier &reserved_index_name) {
	QualifiedName result({schema_qualification}, reserved_index_name);
	return result;
}

QualifiedName PEGTransformerFactory::TransformCatalogReservedSchemaIndex(
    PEGTransformer &transformer, const Identifier &catalog_qualification,
    const Identifier &reserved_schema_qualification, const Identifier &reserved_index_name) {
	QualifiedName result(catalog_qualification, reserved_schema_qualification, reserved_index_name);
	return result;
}

std::unique_ptr<DropStatement>
PEGTransformerFactory::TransformDropSequence(PEGTransformer &transformer, const std::optional<bool> &if_exists,
                                             const std::vector<QualifiedName> &qualified_sequence_name) {
	auto info = std::make_unique<DropInfo>();
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->type = CatalogType::SEQUENCE_ENTRY;
	return MakeDropStatement(std::move(info), qualified_sequence_name);
}

Identifier PEGTransformerFactory::TransformCollationName(PEGTransformer &transformer, const Identifier &identifier) {
	return identifier;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropCollation(PEGTransformer &transformer,
                                                                        const std::optional<bool> &if_exists,
                                                                        const std::vector<Identifier> &collation_name) {
	throw NotImplementedException("Cannot drop collation yet");
	/*
	auto result = make_uniq<DropStatement>();
	auto info = make_uniq<DropInfo>();
	if (collation_name.size() > 1) {
	    throw NotImplementedException("Can only drop one object at a time");
	}
	auto collation = collation_name[0];
	info->catalog = INVALID_CATALOG;
	info->schema = INVALID_SCHEMA;
	info->name = collation;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->type = CatalogType::COLLATION_ENTRY;
	result->info = std::move(info);
	return result;
	*/
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropType(PEGTransformer &transformer,
                                                                   const std::optional<bool> &if_exists,
                                                                   const std::vector<QualifiedName> &qualified_type_name) {
	auto info = std::make_unique<DropInfo>();
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->type = CatalogType::TYPE_ENTRY;
	return MakeDropStatement(std::move(info), qualified_type_name);
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropDomain(PEGTransformer &transformer,
                                                                     const std::optional<bool> &if_exists,
                                                                     const std::vector<QualifiedName> &qualified_type_name) {
	auto result = TransformDropType(transformer, if_exists, qualified_type_name);
	result->info->is_domain = true;
	return result;
}

bool PEGTransformerFactory::TransformCascadeDropBehavior(PEGTransformer &transformer) {
	return true;
}

bool PEGTransformerFactory::TransformRestrictDropBehavior(PEGTransformer &transformer) {
	return false;
}

bool PEGTransformerFactory::TransformIfExists(PEGTransformer &transformer) {
	return true;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropSecret(PEGTransformer &transformer,
                                                                     const std::optional<SecretPersistType> &temporary,
                                                                     const std::optional<bool> &if_exists,
                                                                     const Identifier &secret_name,
                                                                     const std::optional<Identifier> &drop_secret_storage) {
	auto result = std::make_unique<DropStatement>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::SECRET_ENTRY;
	auto extra_drop_info = std::make_unique<ExtraDropSecretInfo>();
	if (temporary) {
		extra_drop_info->persist_mode = *temporary;
	}

	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->objects.push_back(ObjectReference {QualifiedName(secret_name)});
	if (drop_secret_storage) {
		if (extra_drop_info->persist_mode == SecretPersistType::TEMPORARY) {
			throw ParserException("Can not combine TEMPORARY with specifying a storage for drop secret");
		}
		extra_drop_info->secret_storage = drop_secret_storage->GetIdentifierName();
	}
	info->extra_drop_info = std::move(extra_drop_info);
	result->info = std::move(info);
	return result;
}

Identifier PEGTransformerFactory::TransformDropSecretStorage(PEGTransformer &transformer,
                                                             const Identifier &identifier) {
	return identifier;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropTrigger(PEGTransformer &transformer,
                                                                      const std::optional<bool> &if_exists,
                                                                      const Identifier &trigger_name,
                                                                      std::unique_ptr<BaseTableRef> base_table_name) {
	auto result = std::make_unique<DropStatement>();
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::TRIGGER_ENTRY;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	info->objects.push_back(ObjectReference {QualifiedName(trigger_name)});

	auto extra_info = std::make_unique<ExtraDropTriggerInfo>();
	extra_info->base_table = std::move(base_table_name);
	info->extra_drop_info = std::move(extra_info);

	result->info = std::move(info);
	return result;
}

std::unique_ptr<DropStatement> PEGTransformerFactory::TransformDropJob(PEGTransformer &transformer,
                                                                  const std::optional<bool> &if_exists,
                                                                  const std::vector<QualifiedName> &qualified_name) {
	auto info = std::make_unique<DropInfo>();
	info->type = CatalogType::JOB_ENTRY;
	info->if_not_found = if_exists ? OnEntryNotFound::RETURN_NULL : OnEntryNotFound::THROW_EXCEPTION;
	return MakeDropStatement(std::move(info), qualified_name);
}

} // namespace duckdb
