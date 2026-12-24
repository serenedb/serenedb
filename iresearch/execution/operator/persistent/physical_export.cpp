#include "iresearch/execution/operator/persistent/physical_export.hpp"

#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/common/file_system.hpp"
#include "iresearch/common/string_util.hpp"
#include "iresearch/parallel/meta_pipeline.hpp"
#include "iresearch/parallel/pipeline.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/keyword_helper.hpp"
#include "iresearch/parser/parsed_data/alter_job_info.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/create_job_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_sequence_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/planner/database_renamer.hpp"
#include "iresearch/transaction/transaction.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_replace.h>

namespace duckdb {

PhysicalExport::PhysicalExport(PhysicalPlan &physical_plan, std::vector<LogicalType> types, CopyFunction function,
                               std::unique_ptr<CopyInfo> info, idx_t estimated_cardinality,
                               std::unique_ptr<BoundExportData> exported_tables)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXPORT, std::move(types), estimated_cardinality),
      function(std::move(function)), info(std::move(info)), exported_tables(std::move(exported_tables)) {
}

static QualifiedName NameInDatabase(const CatalogEntry &entry, const Identifier &name) {
	auto result = entry.Cast<StandardEntry>().GetQualifiedName(name);
	result.StripCatalog();
	return result;
}

static std::string_view CommentTarget(CatalogEntry &entry) {
	switch (entry.type) {
	case CatalogType::TABLE_ENTRY:
		return "TABLE";
	case CatalogType::VIEW_ENTRY:
		return "VIEW";
	case CatalogType::SEQUENCE_ENTRY:
		return "SEQUENCE";
	case CatalogType::INDEX_ENTRY:
		return "INDEX";
	case CatalogType::TYPE_ENTRY:
		return "TYPE";
	case CatalogType::MACRO_ENTRY:
		return "MACRO";
	case CatalogType::TABLE_MACRO_ENTRY:
		return "MACRO TABLE";
	default:
		return {};
	}
}

static void WriteComments(std::string &out, CatalogEntry &entry) {
	const auto target = CommentTarget(entry);
	if (target.empty()) {
		return;
	}
	auto name = QualifiedName(entry.ParentSchemaPath(), entry.name).ToString();
	if (!entry.comment.IsNull()) {
		absl::StrAppend(&out, "COMMENT ON ", target, " ", name, " IS ", entry.comment.ToSQLString(), ";\n");
	}
	if (entry.type != CatalogType::TABLE_ENTRY) {
		return;
	}
	for (auto &column : entry.Cast<TableCatalogEntry>().GetColumns().Logical()) {
		if (!column.Comment().IsNull()) {
			absl::StrAppend(&out, "COMMENT ON COLUMN ", name, ".", SQLIdentifier::ToString(column.Name()), " IS ",
			                column.Comment().ToSQLString(), ";\n");
		}
	}
}

bool PhysicalExport::QualifyUserTypes(LogicalType &type, const irs::containers::NodeHashMap<idx_t, QualifiedName> &user_types,
                                      bool nested_only) {
	if (!nested_only && type.HasExtensionInfo()) {
		auto &properties = type.GetExtensionInfo()->properties;
		auto oid = properties.find(ExtensionTypeInfo::CATALOG_OID_PROPERTY);
		if (oid != properties.end()) {
			auto user_type = user_types.find(oid->second.GetValue<idx_t>());
			if (user_type != user_types.end()) {
				type = LogicalType::UNBOUND(
				    std::make_unique<TypeExpression>(user_type->second, std::vector<std::unique_ptr<ParsedExpression>>()));
				return true;
			}
		}
	}
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		auto child = ListType::GetChildType(type);
		if (!QualifyUserTypes(child, user_types)) {
			return false;
		}
		type = LogicalType::LIST(child);
		return true;
	}
	case LogicalTypeId::ARRAY: {
		auto child = ArrayType::GetChildType(type);
		if (!QualifyUserTypes(child, user_types)) {
			return false;
		}
		type = LogicalType::ARRAY(child, ArrayType::GetSize(type));
		return true;
	}
	case LogicalTypeId::MAP: {
		auto key = MapType::KeyType(type);
		auto value = MapType::ValueType(type);
		auto changed = QualifyUserTypes(key, user_types);
		changed = QualifyUserTypes(value, user_types) || changed;
		if (!changed) {
			return false;
		}
		type = LogicalType::MAP(std::move(key), std::move(value));
		return true;
	}
	case LogicalTypeId::STRUCT: {
		if (type.HasAlias()) {
			return false;
		}
		auto children = StructType::GetChildTypes(type);
		bool changed = false;
		for (auto &child : children) {
			changed = QualifyUserTypes(child.second, user_types) || changed;
		}
		if (!changed) {
			return false;
		}
		type = LogicalType::STRUCT(std::move(children));
		return true;
	}
	case LogicalTypeId::UNION: {
		auto members = UnionType::CopyMemberTypes(type);
		bool changed = false;
		for (auto &member : members) {
			changed = QualifyUserTypes(member.second, user_types) || changed;
		}
		if (!changed) {
			return false;
		}
		type = LogicalType::UNION(std::move(members));
		return true;
	}
	default:
		return false;
	}
}

void PhysicalExport::QualifyUserTypes(CreateInfo &info,
                                      const irs::containers::NodeHashMap<idx_t, QualifiedName> &user_types) {
	switch (info.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &columns = info.Cast<CreateTableInfo>().columns;
		for (idx_t i = 0; i < columns.LogicalColumnCount(); i++) {
			auto &column = columns.GetColumnMutable(LogicalIndex(i));
			auto type = column.Type();
			if (QualifyUserTypes(type, user_types)) {
				column.SetType(type);
			}
		}
		break;
	}
	case CatalogType::TYPE_ENTRY: {
		auto &type_info = info.Cast<CreateTypeInfo>();
		QualifyUserTypes(type_info.type, user_types, !type_info.domain_info);
		break;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		for (auto &macro : info.Cast<CreateMacroInfo>().macros) {
			for (auto *types : {&macro->types, &macro->return_types}) {
				for (auto &type : *types) {
					QualifyUserTypes(type, user_types);
				}
			}
		}
		break;
	default:
		break;
	}
}

static std::string SequenceSetval(const CreateSequenceInfo &info, const QualifiedName &name) {
	if (info.usage_count == 0) {
		return std::string();
	}
	const SequenceData data(info);
	int64_t value;
	bool is_called = true;
	if (data.last_value && data.Successor(*data.last_value) == data.counter) {
		value = *data.last_value;
	} else if (data.counter >= data.min_value && data.counter <= data.max_value) {
		value = data.counter;
		is_called = false;
	} else {
		value = data.increment > 0 ? data.max_value : data.min_value;
	}
	return absl::StrCat("SELECT setval(", SQLString::ToString(name.ToString()), ", ", value, ", ",
	                    is_called ? "true" : "false", ");\n");
}

static bool CreatedByOwner(const CatalogEntry &owned) {
	return owned.type == CatalogType::JOB_ENTRY;
}

static AlterJobInfo AlterJob(AlterJobType type, const CatalogEntry &job, const Identifier &name) {
	return AlterJobInfo(type, AlterEntryData(NameInDatabase(job, name), OnEntryNotFound::THROW_EXCEPTION));
}

static void WriteJobState(std::string &out, const CatalogEntry &owner, const CatalogEntry &job) {
	const IdentifierEquality same_name(owner.ParentCatalog().IsCaseSensitive());
	if (!same_name(job.name, owner.name)) {
		auto rename = AlterJob(AlterJobType::RENAME, job, owner.name);
		rename.new_name = job.name;
		absl::StrAppend(&out, rename.ToString(), "\n");
	}
	auto info = job.GetInfo();
	auto &job_info = info->Cast<CreateJobInfo>();
	auto reschedule = AlterJob(AlterJobType::SET_SCHEDULE, job, job.name);
	reschedule.schedule = job_info.schedule;
	absl::StrAppend(&out, reschedule.ToString(), "\n");
	if (job_info.suspended) {
		absl::StrAppend(&out, AlterJob(AlterJobType::SUSPEND, job, job.name).ToString(), "\n");
	}
}

optional_ptr<const ColumnDefinition> PhysicalExport::OwningColumn(CatalogTransaction transaction,
                                                                  const TableCatalogEntry &table,
                                                                  const CatalogEntry &owned) {
	if (owned.type != CatalogType::SEQUENCE_ENTRY) {
		return nullptr;
	}
	auto &owner = owned.Cast<SequenceCatalogEntry>().owner_column;
	auto sequence = owned.ParentSchema(transaction).GetQualifiedName(owned.name);
	IdentifierEquality equals(table.ParentCatalog().IsCaseSensitive());
	for (auto &column : table.GetColumns().Logical()) {
		if (owner.IsValid() ? owner.GetIndex() == column.CatalogOid()
		                    : Binder::DefaultNamesSequence(column, sequence, equals)) {
			return column;
		}
	}
	return nullptr;
}

static bool DependsOn(CatalogTransaction transaction, CatalogEntry &entry, const CatalogEntry &on,
                      catalog_entry_set_t &visited) {
	if (RefersToSameObject(entry, on)) {
		return true;
	}
	if (!visited.insert(entry).second) {
		return false;
	}
	bool depends = false;
	entry.ParentCatalog().ScanSubjects(transaction, entry, [&](CatalogEntry &subject) {
		depends = depends || DependsOn(transaction, subject, on, visited);
	});
	return depends;
}

static bool WaitsForData(CatalogTransaction transaction, const CatalogEntry &entry, const Constraint &constraint) {
	if (!constraint.validated) {
		return true;
	}
	if (constraint.type != ConstraintType::FOREIGN_KEY) {
		return false;
	}
	auto &key = constraint.Cast<ForeignKeyConstraint>().info;
	if (key.type != ForeignKeyType::FK_TYPE_FOREIGN_KEY_TABLE) {
		return false;
	}
	auto referenced = entry.ParentSchema(transaction).GetEntry(transaction, CatalogType::TABLE_ENTRY, key.table);
	catalog_entry_set_t visited;
	return referenced && DependsOn(transaction, *referenced, entry, visited);
}

void PhysicalExport::RemoveLateConstraints(CatalogTransaction transaction, const CatalogEntry &entry,
                                           CreateInfo &info) {
	const auto is_late = [&](const std::unique_ptr<Constraint> &constraint) {
		return WaitsForData(transaction, entry, *constraint);
	};
	if (info.type == CatalogType::TABLE_ENTRY) {
		std::erase_if(info.Cast<CreateTableInfo>().constraints, is_late);
	} else if (info.type == CatalogType::TYPE_ENTRY && info.Cast<CreateTypeInfo>().domain_info) {
		std::erase_if(info.Cast<CreateTypeInfo>().domain_info->constraints, is_late);
	}
}

std::vector<std::unique_ptr<AlterInfo>> PhysicalExport::LateConstraints(CatalogTransaction transaction,
                                                                        const CatalogEntry &entry,
                                                                        const Identifier &target_catalog) {
	std::vector<std::unique_ptr<AlterInfo>> result;
	const AlterEntryData target(QualifiedName::FromCatalogSchema(target_catalog, entry.ParentSchemaPath(), entry.name),
	                            OnEntryNotFound::THROW_EXCEPTION);
	if (entry.type == CatalogType::TABLE_ENTRY) {
		for (auto &constraint : entry.Cast<TableCatalogEntry>().GetConstraints()) {
			if (WaitsForData(transaction, entry, *constraint)) {
				auto late = constraint->Copy();
				late->oid = 0;
				result.push_back(std::make_unique<AddConstraintInfo>(target, std::move(late)));
			}
		}
	} else if (entry.type == CatalogType::TYPE_ENTRY && entry.Cast<TypeCatalogEntry>().domain_info) {
		for (auto &constraint : entry.Cast<TypeCatalogEntry>().domain_info->constraints) {
			if (WaitsForData(transaction, entry, *constraint)) {
				auto alter = std::make_unique<AlterDomainInfo>(AlterDomainType::ADD_CONSTRAINT, target);
				alter->constraint = constraint->Copy();
				result.push_back(std::move(alter));
			}
		}
	}
	return result;
}

static void WriteOwnedBy(std::string &out, CatalogTransaction transaction, const TableCatalogEntry &table,
                         const CatalogEntry &owned) {
	if (table.ParentCatalog().Compatibility() != SqlCompatibility::POSTGRES || owned.internal) {
		return;
	}
	auto column = PhysicalExport::OwningColumn(transaction, table, owned);
	if (!column) {
		return;
	}
	ChangeOwnershipInfo ownership(owned.type,
	                              AlterEntryData(NameInDatabase(owned, owned.name), OnEntryNotFound::THROW_EXCEPTION),
	                              Identifier(), Identifier());
	ownership.owner_path = {table.name, column->Name()};
	absl::StrAppend(&out, ownership.ToString(), "\n");
}

static void WriteOwnedEntries(std::string &out, Catalog &catalog, CatalogTransaction transaction, CatalogEntry &owner) {
	for (auto &owned : catalog.OwnedEntries(transaction, owner)) {
		if (owned.get().type == CatalogType::JOB_ENTRY) {
			WriteJobState(out, owner, owned);
		} else if (owner.type == CatalogType::TABLE_ENTRY) {
			WriteOwnedBy(out, transaction, owner.Cast<TableCatalogEntry>(), owned);
		}
	}
}

static void WriteCatalogEntries(std::string &out, Catalog &catalog, CatalogTransaction transaction,
                                catalog_entry_vector_t &entries) {
	irs::containers::NodeHashMap<idx_t, QualifiedName> user_types;
	for (auto &entry : entries) {
		if (entry.get().type == CatalogType::TYPE_ENTRY && !entry.get().internal) {
			user_types.emplace(entry.get().oid, QualifiedName(entry.get().ParentSchemaPath(), entry.get().name));
		}
	}
	const DatabaseRenamer without_database(transaction.GetContext(), catalog);
	for (auto &entry : entries) {
		if (entry.get().internal || (entry.get().type == CatalogType::SCHEMA_ENTRY &&
		                             entry.get().name == entry.get().ParentCatalog().GetDefaultSchema())) {
			continue;
		}
		if (CreatedByOwner(entry) && catalog.OwnerOf(transaction, entry)) {
			continue;
		}
		auto create_info = entry.get().GetInfo(transaction);
		PhysicalExport::RemoveLateConstraints(transaction, entry, *create_info);
		PhysicalExport::QualifyUserTypes(*create_info, user_types);
		std::string setval;
		if (create_info->type == CatalogType::SEQUENCE_ENTRY) {
			auto &sequence = create_info->Cast<CreateSequenceInfo>();
			setval = SequenceSetval(sequence, QualifiedName(entry.get().ParentSchemaPath(), entry.get().name));
			if (sequence.recorded_start) {
				sequence.start_value = *sequence.recorded_start;
			}
		}
		try {
			// the catalog is implied by the database the export is imported into - keep only the schema path
			without_database.Rename(*create_info);
			out += create_info->ToString();
		} catch (const NotImplementedException &) {
			out += entry.get().ToSQL();
		}
		absl::StrAppend(&out, "\n", setval);
		WriteComments(out, entry.get());
		WriteOwnedEntries(out, catalog, transaction, entry);
	}
	out += "\n";
}

static void OrderEntry(Catalog &catalog, CatalogTransaction transaction, const catalog_entry_set_t &exported,
                       CatalogEntry &entry, catalog_entry_set_t &visited, catalog_entry_vector_t &order) {
	if (!exported.count(entry) || !visited.insert(entry).second) {
		return;
	}
	if (CreatedByOwner(entry)) {
		if (auto owner = catalog.OwnerOf(transaction, entry)) {
			OrderEntry(catalog, transaction, exported, *owner, visited, order);
		}
	}
	catalog.ScanSubjects(transaction, entry, [&](CatalogEntry &subject) {
		OrderEntry(catalog, transaction, exported, subject, visited, order);
	});
	order.push_back(entry);
}

void PhysicalExport::OrderEntries(Catalog &catalog, CatalogTransaction transaction, catalog_entry_vector_t &entries) {
	catalog_entry_set_t exported(entries.begin(), entries.end());
	catalog_entry_set_t visited;
	catalog_entry_vector_t order;
	for (auto &entry : entries) {
		OrderEntry(catalog, transaction, exported, entry, visited, order);
	}
	entries = std::move(order);
}

static void WriteStringToFile(FileSystem &fs, const std::string &content, const std::string &path) {
	auto handle = fs.OpenFile(path, FileFlags::FILE_FLAGS_WRITE | FileFlags::FILE_FLAGS_FILE_CREATE_NEW |
	                                    FileLockType::WRITE_LOCK);
	fs.Write(*handle, (void *)content.c_str(), NumericCast<int64_t>(content.size()));
	handle.reset();
}

static void WriteCopyStatement(FileSystem &fs, std::string &out, CopyInfo &info, ExportedTableData &exported_table,
                               TableCatalogEntry &table) {
	//! NOTE: The catalog is explicitly not set here
	auto table_name = exported_table.qualified_name;
	table_name.StripCatalog();
	absl::StrAppend(&out, "COPY ", table_name.ToString(QualifiedNameToStringMode::HIDE_DEFAULT_SCHEMA));
	std::vector<std::string> columns;
	bool has_generated = false;
	for (auto &column : table.GetColumns().Physical()) {
		if (column.Generated()) {
			has_generated = true;
		} else {
			columns.push_back(SQLIdentifier::ToString(column.Name()));
		}
	}
	if (has_generated) {
		absl::StrAppend(&out, " (", absl::StrJoin(columns, ", "), ")");
	}
	// write the copy options
	absl::StrAppend(&out, " FROM ", SQLString::ToString(absl::StrReplaceAll(exported_table.file_path, {{"\\", "/"}})),
	                " (FORMAT '", info.format, "'");
	if (info.format == "csv") {
		info.options.erase("force_not_null");
		for (auto &not_null_column : exported_table.not_null_columns) {
			info.options["force_not_null"].push_back(not_null_column);
		}
	}
	for (auto &copy_option : info.options) {
		if (copy_option.second.empty()) {
			// empty options are interpreted as TRUE
			copy_option.second.push_back(true);
		}
		auto &name = copy_option.first.GetIdentifierName();
		if (copy_option.second.size() == 1) {
			absl::StrAppend(&out, ", ", name, " ", copy_option.second[0].ToSQLString());
		} else {
			// For Lists
			absl::StrAppend(&out, ", ", name, " (",
			                absl::StrJoin(copy_option.second, ", ",
			                              [](std::string *list, const Value &value) { *list += value.ToSQLString(); }),
			                ")");
		}
	}
	out += ");\n";
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class ExportSourceState : public GlobalSourceState {
public:
	ExportSourceState() : finished(false) {
	}

	bool finished;
};

std::unique_ptr<GlobalSourceState> PhysicalExport::GetGlobalSourceState(ClientContext &context) const {
	return std::make_unique<ExportSourceState>();
}

void PhysicalExport::ExtractEntries(ClientContext &context, std::vector<std::reference_wrapper<SchemaCatalogEntry>> &schema_list,
                                    ExportEntries &result) {
	for (auto &schema_p : schema_list) {
		auto &schema = schema_p.get();
		auto &catalog = schema.ParentCatalog();
		if (catalog.IsSystemCatalog() || catalog.IsTemporaryCatalog()) {
			continue;
		}
		if (!schema.internal) {
			result.schemas.push_back(schema);
		}
		schema.Scan(context, CatalogType::TABLE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal) {
				return;
			}
			if (entry.type != CatalogType::TABLE_ENTRY) {
				result.views.push_back(entry);
			}
			if (entry.type == CatalogType::TABLE_ENTRY) {
				result.tables.push_back(entry);
			}
		});
		schema.Scan(context, CatalogType::SEQUENCE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal) {
				return;
			}
			result.sequences.push_back(entry);
		});
		schema.Scan(context, CatalogType::TYPE_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal) {
				return;
			}
			result.custom_types.push_back(entry);
		});
		schema.Scan(context, CatalogType::INDEX_ENTRY, [&](CatalogEntry &entry) {
			if (entry.internal) {
				return;
			}
			result.indexes.push_back(entry);
		});
		schema.Scan(context, CatalogType::MACRO_ENTRY, [&](CatalogEntry &entry) {
			if (!entry.internal && entry.type == CatalogType::MACRO_ENTRY) {
				result.macros.push_back(entry);
			}
		});
		schema.Scan(context, CatalogType::TABLE_MACRO_ENTRY, [&](CatalogEntry &entry) {
			if (!entry.internal && entry.type == CatalogType::TABLE_MACRO_ENTRY) {
				result.macros.push_back(entry);
			}
		});
		schema.Scan(context, CatalogType::TOKENIZER_ENTRY, [&](CatalogEntry &entry) {
			if (!entry.internal) {
				result.tokenizers.push_back(entry);
			}
		});
		schema.Scan(context, CatalogType::JOB_ENTRY, [&](CatalogEntry &entry) {
			if (!entry.internal) {
				result.jobs.push_back(entry);
			}
		});
	}
}

static void AddEntries(catalog_entry_vector_t &all_entries, catalog_entry_vector_t &to_add) {
	for (auto &entry : to_add) {
		all_entries.push_back(entry);
	}
	to_add.clear();
}

catalog_entry_vector_t PhysicalExport::GetNaiveExportOrder(ClientContext &context, Catalog &catalog) {
	// gather all catalog types to export
	ExportEntries entries;
	auto schema_list = catalog.GetSchemas(context);
	PhysicalExport::ExtractEntries(context, schema_list, entries);

	// order macro's by timestamp so nested macro's are imported nicely
	absl::c_sort(entries.macros, [](const std::reference_wrapper<CatalogEntry> &lhs, const std::reference_wrapper<CatalogEntry> &rhs) {
		return lhs.get().oid < rhs.get().oid;
	});

	catalog_entry_vector_t catalog_entries;
	idx_t size = 0;
	size += entries.schemas.size();
	size += entries.custom_types.size();
	size += entries.sequences.size();
	size += entries.tables.size();
	size += entries.views.size();
	size += entries.indexes.size();
	size += entries.macros.size();
	size += entries.tokenizers.size();
	size += entries.jobs.size();
	catalog_entries.reserve(size);
	AddEntries(catalog_entries, entries.schemas);
	AddEntries(catalog_entries, entries.sequences);
	AddEntries(catalog_entries, entries.custom_types);
	AddEntries(catalog_entries, entries.tokenizers);
	AddEntries(catalog_entries, entries.tables);
	AddEntries(catalog_entries, entries.macros);
	AddEntries(catalog_entries, entries.views);
	AddEntries(catalog_entries, entries.indexes);
	AddEntries(catalog_entries, entries.jobs);
	return catalog_entries;
}

SourceResultType PhysicalExport::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &state = input.global_state.Cast<ExportSourceState>();
	if (state.finished) {
		return SourceResultType::FINISHED;
	}

	auto &ccontext = context.client;
	auto &fs = FileSystem::GetFileSystem(ccontext);

	auto &catalog = Catalog::GetCatalog(ccontext, info->GetQualifiedName().Catalog());

	auto transaction = catalog.GetCatalogTransaction(ccontext);
	catalog_entry_vector_t catalog_entries;
	catalog_entries = GetNaiveExportOrder(context.client, catalog);
	OrderEntries(catalog, transaction, catalog_entries);

	// write the schema.sql file
	std::string schema_sql;
	WriteCatalogEntries(schema_sql, catalog, transaction, catalog_entries);
	WriteStringToFile(fs, schema_sql, fs.JoinPath(info->file_path, "schema.sql"));

	// write the load.sql file
	// for every table, we write COPY INTO statement with the specified options
	std::string load_sql;
	for (idx_t i = 0; i < exported_tables->data.size(); i++) {
		auto exported_table_info = exported_tables->data[i].table_data;
		WriteCopyStatement(fs, load_sql, *info, exported_table_info, exported_tables->data[i].entry);
	}
	const DatabaseRenamer without_database(context.client, catalog);
	for (auto &entry : catalog_entries) {
		for (auto &alter : LateConstraints(transaction, entry, Identifier())) {
			without_database.Rename(*alter);
			absl::StrAppend(&load_sql, alter->ToString(), "\n");
		}
	}
	WriteStringToFile(fs, load_sql, fs.JoinPath(info->file_path, "load.sql"));
	state.finished = true;

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PhysicalExport::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	// nop
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Pipeline Construction
//===--------------------------------------------------------------------===//
void PhysicalExport::BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) {
	// EXPORT has an optional child
	// we only need to schedule child pipelines if there is a child
	auto &state = meta_pipeline.GetState();
	state.SetPipelineSource(current, *this);
	if (children.empty()) {
		return;
	}
	PhysicalOperator::BuildPipelines(current, meta_pipeline);
}

std::vector<std::reference_wrapper<const PhysicalOperator>> PhysicalExport::GetSources() const {
	return {*this};
}

} // namespace duckdb
