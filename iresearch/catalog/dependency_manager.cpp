#include "iresearch/catalog/dependency_manager.hpp"
#include "iresearch/transaction/transaction_data.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/duck_catalog.hpp"
#include "iresearch/catalog/catalog_entry.hpp"
#include "iresearch/catalog/privileges.hpp"
#include "iresearch/common/enums/database_modification_type.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/client_context.hpp"
#include "iresearch/main/database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/transaction/meta_transaction.hpp"
#include "iresearch/parser/expression/constant_expression.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/common/enums/catalog_type.hpp"
#include "iresearch/catalog/catalog_entry/dependency/dependency_entry.hpp"
#include "iresearch/catalog/catalog_entry/dependency/dependency_subject_entry.hpp"
#include "iresearch/catalog/catalog_entry/dependency/dependency_dependent_entry.hpp"
#include "iresearch/catalog/catalog_entry/duck_schema_entry.hpp"
#include "iresearch/common/queue.hpp"
#include "iresearch/catalog/catalog_entry/table_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/trigger_catalog_entry.hpp"
#include "iresearch/parser/parsed_data/alter_table_info.hpp"
#include "iresearch/parser/parsed_data/alter_sequence_info.hpp"
#include "iresearch/parser/constraints/foreign_key_constraint.hpp"
#include "iresearch/parser/constraints/unique_constraint.hpp"
#include "iresearch/catalog/dependency_catalog_set.hpp"
#include "iresearch/parser/qualified_name.hpp"

#include "iresearch/common/printer.hpp"
#include "iresearch/common/sql_identifier.hpp"

namespace duckdb {

static void AssertMangledName(const string &mangled_name, idx_t expected_null_bytes) {
#ifdef DEBUG
	idx_t nullbyte_count = 0;
	for (auto &ch : mangled_name) {
		nullbyte_count += ch == '\0';
	}
	D_ASSERT(nullbyte_count == expected_null_bytes);
#endif
}

MangledEntryName::MangledEntryName(const CatalogEntryInfo &info) {
	auto &type = info.type;
	auto &schema_path = info.schema_path;
	auto &name = info.name;
	auto &table = info.table;

	// Format: Type\0[Schema\0 for each containing schema]Name[\0Table][\0\0Catalog] - the schema path is null-separated
	// so distinct paths produce distinct keys (SQL identifiers cannot contain null bytes).
	string mangled = CatalogTypeToString(type) + '\0';
	for (auto &schema : schema_path) {
		mangled += schema.GetIdentifierName() + '\0';
	}
	mangled += name;
	idx_t expected_null_bytes = 1 + schema_path.size();
	if (!table.empty()) {
		mangled += '\0' + table.GetIdentifierName();
		expected_null_bytes++;
	}
	if (!info.catalog.empty()) {
		mangled += string(2, '\0') + info.catalog.GetIdentifierName();
		expected_null_bytes += 2;
	}
	this->name = Identifier(mangled);
	AssertMangledName(this->name.GetIdentifierName(), expected_null_bytes);
}

MangledDependencyName::MangledDependencyName(const MangledEntryName &from, const MangledEntryName &to) {
	this->name = Identifier(from.name + '\0' + to.name);
#ifdef DEBUG
	auto count_nulls = [](const Identifier &id) {
		idx_t count = 0;
		for (auto ch : id.GetIdentifierName()) {
			count += ch == '\0';
		}
		return count;
	};
	// the two mangled entry names (each Type\0[Schema\0...]Name) joined by a separator null byte
	AssertMangledName(this->name.GetIdentifierName(), count_nulls(from.name) + count_nulls(to.name) + 1);
#endif
}

DependencyManager::DependencyManager(DuckCatalog &catalog) : catalog(catalog), subjects(catalog), dependents(catalog) {
}

vector<Identifier> DependencyManager::GetSchemaPath(const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath();
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return vector<Identifier>();
	}
	return entry.ParentSchemaPath();
}

vector<Identifier> DependencyManager::GetSchemaPath(CatalogTransaction transaction, const CatalogEntry &entry) {
	if (entry.type == CatalogType::SCHEMA_ENTRY) {
		return entry.Cast<SchemaCatalogEntry>().GetParentSchemaPath(transaction);
	}
	if (IsCatalogLevel(entry.type) || entry.type == CatalogType::REPLICATION_ORIGIN_ENTRY) {
		return vector<Identifier>();
	}
	return entry.ParentSchemaPath(transaction);
}

MangledEntryName DependencyManager::MangleName(const CatalogEntryInfo &info) {
	return MangledEntryName(info);
}

MangledEntryName DependencyManager::MangleName(const CatalogEntry &entry) {
	if (entry.type == CatalogType::DEPENDENCY_ENTRY) {
		auto &dependency_entry = entry.Cast<DependencyEntry>();
		return dependency_entry.EntryMangledName();
	}
	return MangleName(GetLookupProperties(entry));
}

DependencyInfo DependencyInfo::FromSubject(DependencyEntry &dep) {
	return DependencyInfo {/*dependent = */ dep.Dependent(),
	                       /*subject = */ dep.Subject()};
}

DependencyInfo DependencyInfo::FromDependent(DependencyEntry &dep) {
	return DependencyInfo {/*dependent = */ dep.Dependent(),
	                       /*subject = */ dep.Subject()};
}

// ----------- DEPENDENCY_MANAGER -----------

bool DependencyManager::IsSystemEntry(const CatalogEntry &entry) const {
	if (entry.internal) {
		return true;
	}

	switch (entry.type) {
	case CatalogType::DEPENDENCY_ENTRY:
	case CatalogType::DATABASE_ENTRY:
	case CatalogType::RENAMED_ENTRY:
		return true;
	default:
		return false;
	}
}

CatalogSet &DependencyManager::Dependents() {
	return dependents;
}

CatalogSet &DependencyManager::Subjects() {
	return subjects;
}

void DependencyManager::ScanSetInternal(CatalogTransaction transaction, const CatalogEntryInfo &info,
                                        bool scan_subjects, dependency_callback_t &callback) {
	catalog_entry_set_t other_entries;

	auto cb = [&](CatalogEntry &other) {
		D_ASSERT(other.type == CatalogType::DEPENDENCY_ENTRY);
		auto &other_entry = other.Cast<DependencyEntry>();
#ifdef DEBUG
		auto side = other_entry.Side();
		if (scan_subjects) {
			D_ASSERT(side == DependencyEntryType::SUBJECT);
		} else {
			D_ASSERT(side == DependencyEntryType::DEPENDENT);
		}

#endif

		other_entries.insert(other_entry);
		callback(other_entry);
	};

	if (scan_subjects) {
		DependencyCatalogSet subjects(Subjects(), info);
		subjects.Scan(transaction, cb);
	} else {
		DependencyCatalogSet dependents(Dependents(), info);
		dependents.Scan(transaction, cb);
	}

#ifdef DEBUG
	// Verify some invariants
	// Every dependency should have a matching dependent in the other set
	// And vice versa
	auto mangled_name = MangleName(info);

	if (scan_subjects) {
		for (auto &entry : other_entries) {
			auto other_info = GetLookupProperties(entry);
			DependencyCatalogSet other_dependents(Dependents(), other_info);

			// Verify that the other half of the dependency also exists
			auto dependent = other_dependents.GetEntryDetailed(transaction, mangled_name);
			D_ASSERT(dependent.reason != CatalogSet::EntryLookup::FailureReason::NOT_PRESENT);
		}
	} else {
		for (auto &entry : other_entries) {
			auto other_info = GetLookupProperties(entry);
			DependencyCatalogSet other_subjects(Subjects(), other_info);

			// Verify that the other half of the dependent also exists
			auto subject = other_subjects.GetEntryDetailed(transaction, mangled_name);
			D_ASSERT(subject.reason != CatalogSet::EntryLookup::FailureReason::NOT_PRESENT);
		}
	}
#endif
}

void DependencyManager::ScanDependents(CatalogTransaction transaction, const CatalogEntryInfo &info,
                                       dependency_callback_t &callback) {
	ScanSetInternal(transaction, info, false, callback);
}

void DependencyManager::ScanSubjects(CatalogTransaction transaction, const CatalogEntryInfo &info,
                                     dependency_callback_t &callback) {
	ScanSetInternal(transaction, info, true, callback);
}

void DependencyManager::RemoveDependency(CatalogTransaction transaction, const DependencyInfo &info) {
	auto &dependent = info.dependent;
	auto &subject = info.subject;

	// The dependents of the dependency (target)
	DependencyCatalogSet dependents(Dependents(), subject.entry);
	// The subjects of the dependencies of the dependent
	DependencyCatalogSet subjects(Subjects(), dependent.entry);

	auto dependent_mangled = MangledEntryName(dependent.entry);
	auto subject_mangled = MangledEntryName(subject.entry);

	auto dependent_p = dependents.GetEntry(transaction, dependent_mangled);
	if (dependent_p) {
		// 'dependent' is no longer inhibiting the deletion of 'dependency'
		dependents.DropEntry(transaction, dependent_mangled, false);
	}
	auto subject_p = subjects.GetEntry(transaction, subject_mangled);
	if (subject_p) {
		// 'dependency' is no longer required by 'dependent'
		subjects.DropEntry(transaction, subject_mangled, false);
	}
}

void DependencyManager::CreateSubject(CatalogTransaction transaction, const DependencyInfo &info) {
	auto &from = info.dependent.entry;

	DependencyCatalogSet set(Subjects(), from);
	auto dep = make_uniq_base<DependencyEntry, DependencySubjectEntry>(catalog, info);
	auto entry_name = dep->EntryMangledName();

	//! Add to the list of objects that 'dependent' has a dependency on
	set.CreateEntry(transaction, entry_name, std::move(dep));
}

void DependencyManager::CreateDependent(CatalogTransaction transaction, const DependencyInfo &info) {
	auto &from = info.subject.entry;

	DependencyCatalogSet set(Dependents(), from);
	auto dep = make_uniq_base<DependencyEntry, DependencyDependentEntry>(catalog, info);
	auto entry_name = dep->EntryMangledName();

	//! Add to the list of object that depend on 'subject'
	set.CreateEntry(transaction, entry_name, std::move(dep));
}

static string CatalogEntryInfoToString(const CatalogEntryInfo &entry) {
	auto schema = StringUtil::Join(entry.schema_path, entry.schema_path.size(), ".",
	                               [](const Identifier &id) { return SQLIdentifier::ToString(id); });
	return schema + "." + SQLIdentifier::ToString(entry.name) +
	       StringUtil::Format("(%s)", CatalogTypeToString(entry.type));
}

void DependencyManager::CreateDependency(CatalogTransaction transaction, DependencyInfo &info) {
	auto subject_entry = LookupEntry(transaction, info.subject.entry);
	if (subject_entry && subject_entry->internal) {
		return;
	}
	info.subject.oid = subject_entry ? subject_entry->oid : optional_idx();
	if (!subject_entry && info.subject.entry.catalog.empty()) {
		throw InternalException("Couldn't locate entry: '%s'", CatalogEntryInfoToString(info.subject.entry));
	}

	DependencyCatalogSet subjects(Subjects(), info.dependent.entry);
	DependencyCatalogSet dependents(Dependents(), info.subject.entry);

	auto subject_mangled = MangleName(info.subject.entry);
	auto dependent_mangled = MangleName(info.dependent.entry);

	auto &dependent_flags = info.dependent.flags;
	auto &subject_flags = info.subject.flags;

	auto existing_subject = subjects.GetEntry(transaction, subject_mangled);
	auto existing_dependent = dependents.GetEntry(transaction, dependent_mangled);

	// Inherit the existing flags and drop the existing entry if present
	if (existing_subject) {
		auto &existing = existing_subject->Cast<DependencyEntry>();
		auto existing_flags = existing.Subject().flags;
		if (existing_flags != subject_flags) {
			subject_flags.Apply(existing_flags);
		}
		subjects.DropEntry(transaction, subject_mangled, false, false);
	}
	if (existing_dependent) {
		auto &existing = existing_dependent->Cast<DependencyEntry>();
		auto existing_flags = existing.Dependent().flags;
		if (existing_flags != dependent_flags) {
			dependent_flags.Apply(existing_flags);
		}
		auto &existing_subdependencies = existing.Dependent().subdependencies;
		info.dependent.subdependencies.insert(existing_subdependencies.begin(), existing_subdependencies.end());
		dependents.DropEntry(transaction, dependent_mangled, false, false);
	}

	// Create an entry in the dependents map of the object that is the target of the dependency
	CreateDependent(transaction, info);
	// Create an entry in the subjects map of the object that is targeting another entry
	CreateSubject(transaction, info);
}

static CatalogEntryInfo SubjectInfo(const CatalogEntry &object, const LogicalDependency &dependency) {
	auto subject = dependency.entry;
	if (dependency.catalog != object.ParentCatalog().GetName()) {
		subject.catalog = dependency.catalog;
	}
	return subject;
}

void DependencyManager::CreateDependencies(CatalogTransaction transaction, const CatalogEntry &object,
                                           const LogicalDependencyList &dependencies) {
	const auto object_info = GetLookupProperties(transaction, object);
	// check for each object in the sources if they were not deleted yet
	for (auto &dependency : dependencies.Set()) {
		if (dependency.catalog != object.ParentCatalog().GetName()) {
			throw DependencyException(
			    "Error adding dependency for object %s - dependency %s is in catalog "
			    "%s, which does not match the catalog %s.\nCross catalog dependencies are not supported.",
			    object.name, dependency.entry.name, dependency.catalog, object.ParentCatalog().GetName());
		}
	}

	// add the object to the dependents_map of each object that it depends on
	// backward compatibility for indexes: they differed from the default and were actually never blocking, so correct
	// that legacy placeholder value for them specifically, for storage files that were written before we started
	// serializing flags
	const auto legacy_marker = DependencyDependentFlags().SetBlocking();
	for (auto &dependency : dependencies.Set()) {
		auto subject_info = SubjectInfo(object, dependency);
		if (subject_info == object_info) {
			continue;
		}
		auto flags = dependency.flags;
		if (object.type == CatalogType::INDEX_ENTRY && flags == legacy_marker) {
			// the legacy flags used to be for INDEX_ENTRY before we started serializing flags into the storage
			flags = DependencyDependentFlags();
		}
		DependencyInfo info {/*dependent = */ DependencyDependent {object_info, flags, dependency.subdependencies},
		                     /*subject = */ DependencySubject {subject_info, DependencySubjectFlags(), optional_idx()}};
		CreateDependency(transaction, info);
	}
}

void DependencyManager::RemoveDependencies(CatalogTransaction transaction, const CatalogEntry &object,
                                           const LogicalDependencyList &dependencies) {
	for (auto &dependency : dependencies.Set()) {
		RemoveDependency(transaction,
		                 DependencyInfo {DependencyDependent {GetLookupProperties(transaction, object),
		                                                      DependencyDependentFlags(), subdependency_set_t()},
		                                 DependencySubject {SubjectInfo(object, dependency), DependencySubjectFlags(),
		                                                    optional_idx()}});
	}
}

void DependencyManager::AddObject(CatalogTransaction transaction, CatalogEntry &object,
                                  const LogicalDependencyList &dependencies) {
	if (IsSystemEntry(object)) {
		// Don't do anything for this
		return;
	}
	CreateDependencies(transaction, object, dependencies);
}

static bool CascadeDrop(bool cascade, const DependencyDependentFlags &flags) {
	if (cascade) {
		return true;
	}
	if (flags.IsOwnedBy()) {
		// We are owned by this object, while it exists we can not be dropped without cascade.
		return false;
	}
	return !flags.IsBlocking();
}

static bool FollowsSubject(const DependencyDependentFlags &flags) {
	return CascadeDrop(false, flags) && !flags.IsAlterBlocking();
}

CatalogEntryInfo DependencyManager::GetLookupProperties(const CatalogEntry &entry) {
	if (entry.type == CatalogType::DEPENDENCY_ENTRY) {
		auto &dependency_entry = entry.Cast<DependencyEntry>();
		return dependency_entry.EntryInfo();
	}
	if (entry.type == CatalogType::TRIGGER_ENTRY) {
		// triggers live in the catalog set of the table they are defined on, and are only unique within that table
		auto &trigger = entry.Cast<TriggerCatalogEntry>();
		return CatalogEntryInfo {entry.type, GetSchemaPath(entry), entry.name,
		                         trigger.base_table->GetQualifiedName().Name()};
	}
	return CatalogEntryInfo {entry.type, GetSchemaPath(entry), entry.name, Identifier()};
}

CatalogEntryInfo DependencyManager::GetLookupProperties(CatalogTransaction transaction, const CatalogEntry &entry) {
	if (entry.type == CatalogType::DEPENDENCY_ENTRY) {
		return entry.Cast<DependencyEntry>().EntryInfo();
	}
	if (entry.type == CatalogType::TRIGGER_ENTRY) {
		auto &trigger = entry.Cast<TriggerCatalogEntry>();
		return CatalogEntryInfo {entry.type, GetSchemaPath(transaction, entry), entry.name,
		                         trigger.base_table->GetQualifiedName().Name()};
	}
	return CatalogEntryInfo {entry.type, GetSchemaPath(transaction, entry), entry.name, Identifier()};
}

optional_ptr<SchemaCatalogEntry> DependencyManager::NavigateSchemaPath(CatalogTransaction transaction,
                                                                       const vector<Identifier> &schema_path) {
	if (schema_path.empty()) {
		return nullptr;
	}
	return catalog.GetSchema(transaction, schema_path, OnEntryNotFound::RETURN_NULL);
}

optional_ptr<CatalogEntry> DependencyManager::LookupEntry(CatalogTransaction transaction,
                                                          const CatalogEntryInfo &info) {
	auto &type = info.type;
	auto &schema_path = info.schema_path;
	auto &name = info.name;

	if (!info.catalog.empty()) {
		auto db = transaction.context
		              ? DatabaseManager::Get(*transaction.context).GetDatabase(*transaction.context, info.catalog)
		              : nullptr;
		if (!db || !CanDepend(catalog, db->GetCatalog())) {
			return nullptr;
		}
		auto &other = db->GetCatalog();
		auto local = info;
		local.catalog = Identifier();
		return other.GetDependencyManager()->LookupEntry(other.GetCatalogTransaction(*transaction.context), local);
	}
	// navigate the (possibly nested) schema path to the schema that directly contains the entry
	auto schema = NavigateSchemaPath(transaction, schema_path);
	if (type == CatalogType::SCHEMA_ENTRY) {
		// the entry is itself a schema: it lives in the deepest schema's nested-schema set, or the catalog root when
		// the path is empty (a top-level schema)
		auto &container = schema ? schema->Cast<DuckSchemaEntry>().GetCatalogSet(CatalogType::SCHEMA_ENTRY)
		                         : catalog.GetSchemaCatalogSet();
		return container.GetEntry(transaction, name);
	}
	if (!schema) {
		return nullptr;
	}
	if (type == CatalogType::TRIGGER_ENTRY) {
		// triggers are not stored in the schema, look them up through the table they are defined on
		return LookupTrigger(transaction, *schema, info);
	}
	return schema->GetEntry(transaction, type, name);
}

optional_ptr<CatalogEntry> DependencyManager::LookupTrigger(CatalogTransaction transaction,
                                                            SchemaCatalogEntry &schema_entry,
                                                            const CatalogEntryInfo &info) {
	auto table_entry = schema_entry.GetEntry(transaction, CatalogType::TABLE_ENTRY, info.table);
	if (!table_entry || table_entry->type != CatalogType::TABLE_ENTRY) {
		return nullptr;
	}
	return table_entry->Cast<TableCatalogEntry>().GetTrigger(transaction, info.name);
}

optional_ptr<CatalogEntry> DependencyManager::LookupEntry(CatalogTransaction transaction,
                                                          const LogicalDependency &dependency) {
	return LookupEntry(transaction, dependency.entry);
}

LogicalDependency DependencyManager::WithCurrentNames(CatalogTransaction transaction, LogicalDependency dependency) {
	if (auto subject = LookupEntry(transaction, dependency)) {
		dependency.entry = GetLookupProperties(transaction, *subject);
	}
	return dependency;
}

optional_ptr<CatalogEntry> DependencyManager::LookupEntry(CatalogTransaction transaction, CatalogEntry &dependency) {
	if (dependency.type != CatalogType::DEPENDENCY_ENTRY) {
		return &dependency;
	}
	auto &holder = dependency.ParentCatalog();
	if (&holder != &catalog) {
		return holder.GetDependencyManager()->LookupEntry(holder.GetCatalogTransaction(*transaction.context),
		                                                  dependency);
	}
	return LookupEntry(transaction, GetLookupProperties(dependency));
}

bool DependencyManager::CanDepend(Catalog &dependent, Catalog &subject) {
	return &dependent == &subject || (dependent.CrossCatalogDependencies() && subject.CrossCatalogDependencies());
}

void DependencyManager::ScanAllDependents(CatalogTransaction transaction, const CatalogEntryInfo &info,
                                          dependency_callback_t &callback) {
	ScanDependents(transaction, info, callback);
}

void DependencyManager::ScanDependentEntries(CatalogTransaction transaction, CatalogEntry &object,
                                             const std::function<void(CatalogEntry &)> &callback) {
	vector<reference<DependencyEntry>> dependents;
	ScanAllDependents(transaction, GetLookupProperties(object),
	                  [&](DependencyEntry &dep) { dependents.push_back(dep); });
	for (auto &dep : dependents) {
		if (auto entry = LookupEntry(transaction, dep.get())) {
			callback(*entry);
		}
	}
}

void DependencyManager::CleanupDependencies(CatalogTransaction transaction, CatalogEntry &object) {
	// Collect the dependencies
	vector<DependencyInfo> to_remove;

	auto info = GetLookupProperties(transaction, object);
	ScanSubjects(transaction, info,
	             [&](DependencyEntry &dep) { to_remove.push_back(DependencyInfo::FromSubject(dep)); });
	ScanDependents(transaction, info,
	               [&](DependencyEntry &dep) { to_remove.push_back(DependencyInfo::FromDependent(dep)); });

	// Remove the dependency entries
	for (auto &dep : to_remove) {
		RemoveDependency(transaction, dep);
	}
}

void DependencyManager::RemoveDependencyBetween(CatalogTransaction transaction, CatalogEntry &dependent,
                                                CatalogEntry &subject) {
	if (IsSystemEntry(dependent) || IsSystemEntry(subject)) {
		return;
	}
	auto dependent_info = GetLookupProperties(transaction, dependent);
	auto subject_info = GetLookupProperties(transaction, subject);
	auto matches = [](const CatalogEntryInfo &a, const CatalogEntryInfo &b) {
		return a.type == b.type && CatalogEntryInfo::SamePath(a.schema_path, b.schema_path) &&
		       IdentifierEquality(true)(a.name, b.name);
	};
	vector<DependencyInfo> to_remove;
	ScanSubjects(transaction, dependent_info, [&](DependencyEntry &dep) {
		if (matches(dep.EntryInfo(), subject_info)) {
			to_remove.push_back(DependencyInfo::FromSubject(dep));
		}
	});
	for (auto &dep : to_remove) {
		RemoveDependency(transaction, dep);
	}
}

static string EntryToString(const CatalogEntryInfo &info) {
	auto type = info.type;
	switch (type) {
	case CatalogType::TABLE_ENTRY: {
		return StringUtil::Format("table %s", info.name);
	}
	case CatalogType::SCHEMA_ENTRY: {
		return StringUtil::Format("schema %s", info.name);
	}
	case CatalogType::VIEW_ENTRY: {
		return StringUtil::Format("view %s", info.name);
	}
	case CatalogType::INDEX_ENTRY: {
		return StringUtil::Format("index %s", info.name);
	}
	case CatalogType::SEQUENCE_ENTRY: {
		return StringUtil::Format("sequence %s", info.name);
	}
	case CatalogType::COLLATION_ENTRY: {
		return StringUtil::Format("collation %s", info.name);
	}
	case CatalogType::COORDINATE_SYSTEM_ENTRY: {
		return StringUtil::Format("coordinate system %s", info.name);
	}
	case CatalogType::TYPE_ENTRY: {
		return StringUtil::Format("type %s", info.name);
	}
	case CatalogType::TABLE_FUNCTION_ENTRY: {
		return StringUtil::Format("table function %s", info.name);
	}
	case CatalogType::SCALAR_FUNCTION_ENTRY: {
		return StringUtil::Format("scalar function %s", info.name);
	}
	case CatalogType::AGGREGATE_FUNCTION_ENTRY: {
		return StringUtil::Format("aggregate function %s", info.name);
	}
	case CatalogType::PRAGMA_FUNCTION_ENTRY: {
		return StringUtil::Format("pragma function %s", info.name);
	}
	case CatalogType::COPY_FUNCTION_ENTRY: {
		return StringUtil::Format("copy function %s", info.name);
	}
	case CatalogType::MACRO_ENTRY: {
		return StringUtil::Format("macro function %s", info.name);
	}
	case CatalogType::TABLE_MACRO_ENTRY: {
		return StringUtil::Format("table macro function %s", info.name);
	}
	case CatalogType::SECRET_ENTRY: {
		return StringUtil::Format("secret %s", info.name);
	}
	case CatalogType::SECRET_TYPE_ENTRY: {
		return StringUtil::Format("secret type %s", info.name);
	}
	case CatalogType::SECRET_FUNCTION_ENTRY: {
		return StringUtil::Format("secret function %s", info.name);
	}
	case CatalogType::TRIGGER_ENTRY: {
		return StringUtil::Format("trigger %s on table %s", info.name, info.table);
	}
	case CatalogType::TOKENIZER_ENTRY: {
		return StringUtil::Format("tokenizer %s", info.name);
	}
	case CatalogType::JOB_ENTRY: {
		return StringUtil::Format("job %s", info.name);
	}
	case CatalogType::ROLE_ENTRY: {
		return StringUtil::Format("role %s", info.name);
	}
	case CatalogType::FOREIGN_SERVER_ENTRY: {
		return StringUtil::Format("server %s", info.name);
	}
	case CatalogType::SUBSCRIPTION_ENTRY: {
		return StringUtil::Format("subscription %s", info.name);
	}
	case CatalogType::REPLICATION_ORIGIN_ENTRY: {
		return StringUtil::Format("replication origin %s", info.name);
	}
	case CatalogType::DATABASE_ENTRY: {
		return StringUtil::Format("database %s", info.name);
	}
	case CatalogType::TABLESPACE_ENTRY: {
		return StringUtil::Format("tablespace %s", info.name);
	}
	default:
		throw InternalException("CatalogType not handled in EntryToString (DependencyManager) for %s",
		                        CatalogTypeToString(type));
	};
}

static string DependencyToString(const CatalogEntryInfo &subject, const CatalogEntryInfo &dependent) {
	return StringUtil::Format("%s depends on %s.\n", EntryToString(dependent), EntryToString(subject));
}

static string DropErrorToString(const Identifier &name, const string &dependents) {
	return StringUtil::Format("Cannot drop entry %s because there are entries that depend on it.\n%s"
	                          "Use DROP...CASCADE to drop all dependents.",
	                          name, dependents);
}

string DependencyManager::FormatDropError(const CatalogEntry &object,
                                          const vector<reference<CatalogEntry>> &dependents) {
	auto subject = GetLookupProperties(object);
	string result;
	for (auto &dependent : dependents) {
		result += DependencyToString(subject, GetLookupProperties(dependent));
	}
	return DropErrorToString(object.name, result);
}

string DependencyManager::CollectDependents(CatalogTransaction transaction, catalog_entry_set_t &entries,
                                            CatalogEntryInfo &info, catalog_entry_set_t &listed) {
	struct Dependent {
		string line;
		reference<CatalogEntry> entry;
		CatalogEntryInfo info;
	};
	vector<Dependent> ordered;
	ordered.reserve(entries.size());
	for (auto &entry : entries) {
		D_ASSERT(!IsSystemEntry(entry.get()));
		auto other_info = GetLookupProperties(transaction, entry);
		ordered.push_back({DependencyToString(info, other_info), entry, std::move(other_info)});
	}
	std::sort(ordered.begin(), ordered.end(), [](const Dependent &a, const Dependent &b) { return a.line < b.line; });
	string result;
	for (auto &[line, entry, other_info] : ordered) {
		if (!listed.insert(entry).second) {
			continue;
		}
		result += line;
		catalog_entry_set_t entry_dependents;
		ScanDependents(transaction, other_info, [&](DependencyEntry &dep) {
			auto child = LookupEntry(transaction, dep);
			if (!child) {
				return;
			}
			if (!CascadeDrop(false, dep.Dependent().flags)) {
				entry_dependents.insert(*child);
			}
		});
		if (!entry_dependents.empty()) {
			result += CollectDependents(transaction, entry_dependents, other_info, listed);
		}
	}
	return result;
}

void DependencyManager::VerifyExistence(CatalogTransaction transaction, DependencyEntry &object) {
	auto &subject = object.Subject();

	CatalogEntryInfo info;
	if (subject.flags.IsOwnership()) {
		info = object.SourceInfo();
	} else {
		info = object.EntryInfo();
	}
	if (!info.catalog.empty() && info.catalog != catalog.GetName()) {
		return;
	}

	auto &type = info.type;
	auto &schema_path = info.schema_path;
	auto &name = info.name;

	// navigate the (possibly nested) schema path to the schema that directly contains the subject
	auto schema = NavigateSchemaPath(transaction, schema_path);
	CatalogSet::EntryLookup lookup_result;
	if (type == CatalogType::SCHEMA_ENTRY) {
		auto &container = schema ? schema->Cast<DuckSchemaEntry>().GetCatalogSet(CatalogType::SCHEMA_ENTRY)
		                         : catalog.GetSchemaCatalogSet();
		lookup_result = container.GetEntryDetailed(transaction, name);
	} else if (schema) {
		EntryLookupInfo lookup_info(type, QualifiedName(name));
		lookup_result = schema->LookupEntryDetailed(transaction, lookup_info);
	}

	if (lookup_result.reason == CatalogSet::EntryLookup::FailureReason::DELETED) {
		throw DependencyException("Could not commit creation of dependency, subject %s has been deleted", name);
	}
	// The subject still exists by name - check if it is the same object the dependency was created against
	if (!subject.flags.IsOwnership() && subject.oid.IsValid() && lookup_result.result &&
	    lookup_result.result->oid != subject.oid.GetIndex()) {
		throw DependencyException(
		    "Could not commit creation of dependency, subject %s was dropped and re-created by another transaction",
		    object.EntryInfo().name);
	}
}

void DependencyManager::VerifyCommitDrop(CatalogTransaction transaction, VisibilityBound visibility_bound,
                                         CatalogEntry &object_p) {
	auto &object = object_p.type == CatalogType::RENAMED_ENTRY && object_p.HasChild() ? object_p.Child() : object_p;
	if (IsSystemEntry(object)) {
		return;
	}
	auto info = GetLookupProperties(transaction, object);
	ScanDependents(transaction, info, [&](DependencyEntry &dep) {
		auto dep_committed_at = dep.timestamp.load();
		if (dep_committed_at >= visibility_bound) {
			// In the event of a CASCADE, the dependency drop has not committed yet
			// so we would be halted by the existence of a dependency we are already dropping unless we check the
			// timestamp
			//
			// Which differentiates between objects that we were already aware of (and will subsequently be dropped) and
			// objects that were introduced inbetween, which should cause this error:
			throw DependencyException(
			    "Could not commit DROP of %s because a dependency was created after the transaction started",
			    object.name);
		}
	});
	ScanSubjects(transaction, info, [&](DependencyEntry &dep) {
		auto dep_committed_at = dep.timestamp.load();
		if (!dep.Dependent().flags.IsOwnedBy()) {
			return;
		}
		D_ASSERT(dep.Subject().flags.IsOwnership());
		if (dep_committed_at >= visibility_bound) {
			// Same as above, objects that are owned by the object that is being dropped will be dropped as part of this
			// transaction. Only objects that were introduced by other transactions, that this transaction could not
			// see, should cause this error:
			throw DependencyException(
			    "Could not commit DROP of %s because a dependency was created after the transaction started",
			    object.name);
		}
	});
}

catalog_entry_map_t<subdependency_set_t> DependencyManager::CheckDropDependencies(CatalogTransaction transaction,
                                                                                  CatalogEntry &object, bool cascade) {
	catalog_entry_map_t<subdependency_set_t> to_drop;
	if (IsSystemEntry(object)) {
		// Don't do anything for this
		return to_drop;
	}

	catalog_entry_set_t blocking_dependents;

	auto info = GetLookupProperties(transaction, object);
	// Look through all the objects that depend on the 'object'
	ScanAllDependents(transaction, info, [&](DependencyEntry &dep) {
		auto entry = LookupEntry(transaction, dep);
		if (!entry) {
			return;
		}
		const auto &flags = dep.Dependent().flags;
		if (!CascadeDrop(cascade, flags)) {
			// no cascade and there are objects that depend on this object: throw error
			blocking_dependents.insert(*entry);
		} else {
			to_drop[*entry] = dep.Dependent().subdependencies;
		}
	});
	if (!blocking_dependents.empty()) {
		catalog_entry_set_t listed {object};
		throw DependencyException(
		    DropErrorToString(object.name, CollectDependents(transaction, blocking_dependents, info, listed)));
	}

	// Look through all the entries that 'object' depends on
	ScanSubjects(transaction, info, [&](DependencyEntry &dep) {
		auto flags = dep.Subject().flags;
		if (flags.IsOwnership()) {
			// We own this object, it should be dropped along with the table
			auto entry = LookupEntry(transaction, dep);
			to_drop[*entry];
		}
	});
	return to_drop;
}

void DependencyManager::DropSubDependencies(CatalogTransaction transaction, CatalogEntry &table,
                                            const subdependency_set_t &subdependencies) {
	AlterEntryData data(
	    QualifiedName::FromCatalogSchema(catalog.GetName(), table.ParentSchemaPath(transaction), table.name),
	    OnEntryNotFound::THROW_EXCEPTION);
	for (auto &subdependency : subdependencies) {
		switch (subdependency.alter) {
		case AlterTableType::REMOVE_COLUMN: {
			RemoveColumnInfo info(data, subdependency.name.GetIdentifierName(), true, true);
			catalog.Alter(transaction, info);
			break;
		}
		case AlterTableType::SET_DEFAULT: {
			SetDefaultInfo info(data, vector<Identifier> {subdependency.name}, nullptr);
			catalog.Alter(transaction, info);
			break;
		}
		case AlterTableType::DROP_CONSTRAINT: {
			DropConstraintInfo info(data, subdependency.name.GetIdentifierName(), true, false);
			catalog.Alter(transaction, info);
			break;
		}
		default:
			throw InternalException("Unexpected subdependency alter type");
		}
	}
}

void DependencyManager::DropObject(CatalogTransaction transaction, CatalogEntry &object, bool cascade) {
	if (IsSystemEntry(object)) {
		// Don't do anything for this
		return;
	}

	// Check if there are any entries that block the DROP because they still depend on the object
	auto to_drop = CheckDropDependencies(transaction, object, cascade);
	CleanupDependencies(transaction, object);

	catalog_entry_set_t visited;
	catalog_entry_vector_t order;
	for (auto &entry : to_drop) {
		OrderDrop(transaction, entry.first, to_drop, visited, order);
	}
	for (auto &entry : order) {
		auto &dependent = entry.get();
		auto &subdependencies = to_drop.find(dependent)->second;
		auto &holder = dependent.ParentCatalog();
		auto holder_transaction = transaction;
		if (&holder != &catalog) {
			MetaTransaction::Get(*transaction.context)
			    .ModifyDatabase(holder.GetAttached(), DatabaseModificationType::DROP_CATALOG_ENTRY);
			holder_transaction = holder.GetCatalogTransaction(*transaction.context);
		}
		if (dependent.type == CatalogType::TABLE_ENTRY && !subdependencies.empty()) {
			holder.GetDependencyManager()->DropSubDependencies(holder_transaction, dependent, subdependencies);
			continue;
		}
		D_ASSERT(dependent.set);
		dependent.set->DropEntry(holder_transaction, dependent.name, cascade);
	}
}

catalog_entry_vector_t DependencyManager::DropOrder(CatalogTransaction transaction,
                                                    const catalog_entry_vector_t &entries) {
	catalog_entry_map_t<subdependency_set_t> to_drop;
	for (auto &entry : entries) {
		to_drop[entry];
	}
	catalog_entry_set_t visited;
	catalog_entry_vector_t order;
	for (auto &entry : entries) {
		OrderDrop(transaction, entry, to_drop, visited, order);
	}
	return order;
}

void DependencyManager::OrderDrop(CatalogTransaction transaction, CatalogEntry &entry,
                                  const catalog_entry_map_t<subdependency_set_t> &to_drop, catalog_entry_set_t &visited,
                                  catalog_entry_vector_t &order) {
	if (!visited.insert(entry).second) {
		return;
	}
	catalog_entry_vector_t dependents;
	auto &holder = entry.ParentCatalog();
	auto holder_transaction = &holder == &catalog ? transaction : holder.GetCatalogTransaction(*transaction.context);
	holder.GetDependencyManager()->ScanAllDependents(holder_transaction, GetLookupProperties(holder_transaction, entry),
	                                                 [&](DependencyEntry &dep) {
		                                                 auto dependent = LookupEntry(transaction, dep);
		                                                 if (dependent && to_drop.find(*dependent) != to_drop.end()) {
			                                                 dependents.push_back(*dependent);
		                                                 }
	                                                 });
	for (auto &dependent : dependents) {
		OrderDrop(transaction, dependent, to_drop, visited, order);
	}
	order.push_back(entry);
}

void DependencyManager::ReorderEntries(catalog_entry_vector_t &entries) {
	// Read all committed entries. A checkpoint writes internal entries too
	CatalogTransaction transaction(catalog.GetDatabase(), MAX_COMMIT_ID, VisibilityBound::Before(MAX_COMMIT_ID));
	ReorderEntries(entries, transaction, true);
}

void DependencyManager::ReorderEntry(CatalogTransaction transaction, CatalogEntry &entry, catalog_entry_set_t &visited,
                                     catalog_entry_vector_t &order, bool allow_internal) {
	auto &catalog_entry = *LookupEntry(transaction, entry);
	if (visited.count(catalog_entry) || (!allow_internal && catalog_entry.internal)) {
		// Already seen and ordered appropriately
		return;
	}
	visited.insert(catalog_entry);

	// Check if there are any entries that this entry depends on, those are written first
	catalog_entry_vector_t dependents;
	auto info = GetLookupProperties(transaction, entry);
	ScanSubjects(transaction, info, [&](DependencyEntry &dep) {
		if (dep.EntryInfo().catalog.empty()) {
			dependents.emplace_back(dep);
		}
	});
	for (auto &dep : dependents) {
		ReorderEntry(transaction, dep, visited, order, allow_internal);
	}

	// Then write the entry
	order.push_back(catalog_entry);
}

void DependencyManager::ReorderEntries(catalog_entry_vector_t &entries, CatalogTransaction transaction,
                                       bool allow_internal) {
	catalog_entry_vector_t reordered;
	catalog_entry_set_t visited;
	for (auto &entry : entries) {
		ReorderEntry(transaction, entry, visited, reordered, allow_internal);
	}
	// If this would fail, that means there are more entries that we somehow reached through the dependency manager
	// but those entries should not actually be visible to this transaction
	D_ASSERT(entries.size() == reordered.size());
	entries.clear();
	entries = reordered;
}

void DependencyManager::AlterObject(CatalogTransaction transaction, CatalogEntry &old_obj, CatalogEntry &new_obj,
                                    AlterInfo &alter_info) {
	if (IsSystemEntry(new_obj)) {
		D_ASSERT(IsSystemEntry(old_obj));
		// Don't do anything for this
		return;
	}
	const auto old_info = GetLookupProperties(transaction, old_obj);
	const auto new_info = GetLookupProperties(transaction, new_obj);

	vector<DependencyInfo> dependencies;
	string blockers;
	const bool renamed = !IdentifierEquality(true)(old_obj.name, new_obj.name) ||
	                     !CatalogEntryInfo::SamePath(old_info.schema_path, new_info.schema_path);
	vector<pair<reference<Catalog>, DependencyInfo>> foreign_edges;
	// Other entries that depend on us
	ScanAllDependents(transaction, old_info, [&](DependencyEntry &dep) {
		bool disallow_alter = true;
		switch (alter_info.type) {
		case AlterType::ALTER_TABLE: {
			auto &alter_table = alter_info.Cast<AlterTableInfo>();
			switch (alter_table.alter_table_type) {
			case AlterTableType::FOREIGN_KEY_CONSTRAINT: {
				// These alters are made as part of a CREATE or DROP table statement when a foreign key column is
				// present either adding or removing a reference to the referenced primary key table
				disallow_alter = false;
				break;
			}
			case AlterTableType::ADD_COLUMN:
			case AlterTableType::SET_DEFAULT:
			case AlterTableType::SET_COLUMN_COMPRESSION: {
				disallow_alter = false;
				break;
			}
			case AlterTableType::REMOVE_COLUMN: {
				// Index dependents are checked precisely by the storage layer:
				// the DataTable constructor refuses the drop when any index
				// references the removed column (or one after it).
				if (dep.EntryInfo().type == CatalogType::INDEX_ENTRY) {
					disallow_alter = false;
				}
				break;
			}
			case AlterTableType::RENAME_TABLE:
			case AlterTableType::RENAME_COLUMN: {
				// Secondary indexes reference their table by catalog entry and
				// their key columns by storage position, so a rename underneath
				// them does not affect index lookups.
				if (dep.EntryInfo().type == CatalogType::INDEX_ENTRY && catalog.InMemory()) {
					disallow_alter = false;
				}
				break;
			}
			case AlterTableType::RENAME_CONSTRAINT:
			case AlterTableType::SET_TRIGGER_FIRING:
			case AlterTableType::DROP_CONSTRAINT:
			case AlterTableType::SET_TABLE_OPTIONS:
			case AlterTableType::RESET_TABLE_OPTIONS: {
				disallow_alter = false;
				break;
			}
			default:
				break;
			}
			break;
		}
		case AlterType::REPLACE_DEFINITION: {
			if (dep.EntryInfo().type != CatalogType::INDEX_ENTRY || old_obj.type == CatalogType::VIEW_ENTRY) {
				disallow_alter = false;
			}
			break;
		}
		case AlterType::SET_SCHEMA: {
			const auto &flags = dep.Dependent().flags;
			const bool moved_with_owner = alter_info.GetCatalogType() != old_obj.type;
			if (FollowsSubject(flags) || (flags.IsOwnedBy() && moved_with_owner)) {
				disallow_alter = false;
			}
			break;
		}
		case AlterType::SET_COLUMN_COMMENT:
		case AlterType::SET_COMMENT:
		case AlterType::ALTER_PERMISSIONS:
		case AlterType::ALTER_ROLE:
		case AlterType::ALTER_JOB:
		case AlterType::ALTER_TABLESPACE:
		case AlterType::CHANGE_OWNERSHIP: {
			disallow_alter = false;
			break;
		}
		case AlterType::ALTER_SEQUENCE: {
			if (alter_info.Cast<AlterSequenceInfo>().alter_sequence_type == AlterSequenceType::RESTART_SEQUENCE) {
				disallow_alter = false;
			}
			break;
		}
		default:
			break;
		}

		bool renames_owning_table =
		    (alter_info.type == AlterType::ALTER_TABLE &&
		     alter_info.Cast<AlterTableInfo>().alter_table_type == AlterTableType::RENAME_TABLE) ||
		    alter_info.GetNewSchema();
		if (dep.EntryInfo().type == CatalogType::TRIGGER_ENTRY && !dep.Dependent().flags.IsAlterBlocking() &&
		    !renames_owning_table) {
			// a trigger does not prevent altering the table it is defined on unless its body reads from it too
			// or the table is being renamed (its stored identity is keyed on the table's name)
			disallow_alter = false;
		}
		if (disallow_alter) {
			blockers += DependencyToString(old_info, dep.EntryInfo());
			return;
		}

		auto dep_info = DependencyInfo::FromDependent(dep);
		if (&dep.ParentCatalog() != &catalog) {
			if (renamed) {
				foreign_edges.emplace_back(dep.ParentCatalog(), dep_info);
			}
			return;
		}
		dep_info.subject.entry = new_info;
		dependencies.emplace_back(dep_info);
	});
	if (!blockers.empty()) {
		throw DependencyException(StringUtil::Format(
		    "Cannot alter entry \"%s\" because there are entries that depend on it.\n%sDrop the dependent entries "
		    "first and recreate them after the change.",
		    old_obj.name.GetIdentifierName(), blockers));
	}
	// Keep old dependencies
	bool has_new_dependencies = alter_info.new_dependencies.get();
	ScanSubjects(transaction, old_info, [&](DependencyEntry &dep) {
		if (has_new_dependencies && !dep.Subject().flags.IsOwnership()) {
			// The alter provided updated dependencies - skip old non-ownership subject dependencies
			// as they will be replaced by the new dependencies
			return;
		}
		auto entry = LookupEntry(transaction, dep);
		if (!entry) {
			return;
		}

		auto dep_info = DependencyInfo::FromSubject(dep);
		dep_info.dependent.entry = new_info;
		if (has_new_dependencies) {
			dep_info.dependent.flags = DependencyDependentFlags().SetOwnedBy();
			dep_info.dependent.subdependencies.clear();
		}
		dependencies.emplace_back(dep_info);
	});

	if (has_new_dependencies || renamed) {
		// The dependencies have changed (e.g. SET DEFAULT) or the name has changed
		// We need to recreate the dependency links
		CleanupDependencies(transaction, old_obj);
	}

	if (has_new_dependencies) {
		// Add the new dependencies
		CreateDependencies(transaction, new_obj, *alter_info.new_dependencies);
	}

	// Reinstate any old dependencies
	for (auto &dep : dependencies) {
		CreateDependency(transaction, dep);
	}

	for (auto &edge : foreign_edges) {
		auto &holder = edge.first.get();
		MetaTransaction::Get(*transaction.context)
		    .ModifyDatabase(holder.GetAttached(), DatabaseModificationType::CREATE_CATALOG_ENTRY |
		                                              DatabaseModificationType::DROP_CATALOG_ENTRY);
		auto holder_transaction = holder.GetCatalogTransaction(*transaction.context);
		auto &manager = *holder.GetDependencyManager();
		manager.RemoveDependency(holder_transaction, edge.second);
		edge.second.subject.entry = new_info;
		edge.second.subject.entry.catalog = catalog.GetName();
		manager.CreateDependency(holder_transaction, edge.second);
	}
}

void DependencyManager::Scan(
    ClientContext &context,
    const std::function<void(CatalogEntry &, CatalogEntry &, const DependencyDependentFlags &)> &callback) {
	auto transaction = catalog.GetCatalogTransaction(context);
	lock_guard<mutex> write_lock(catalog.GetWriteLock());

	// All the objects registered in the dependency manager
	catalog_entry_set_t entries;
	dependents.Scan(transaction, [&](CatalogEntry &set) {
		auto entry = LookupEntry(transaction, set);
		if (!entry) {
			return;
		}
		entries.insert(*entry);
	});

	// For every registered entry, get the dependents
	for (auto &entry : entries) {
		auto entry_info = GetLookupProperties(transaction, entry);
		// Scan all the dependents of the entry
		ScanDependents(transaction, entry_info, [&](DependencyEntry &dependent) {
			auto dep = LookupEntry(transaction, dependent);
			if (!dep) {
				return;
			}
			auto &dependent_entry = *dep;
			callback(entry, dependent_entry, dependent.Dependent().flags);
		});
	}
}

void DependencyManager::ScanEdges(
    CatalogTransaction transaction, CatalogEntry &entry, bool subjects,
    const std::function<void(CatalogEntry &, const DependencyDependentFlags &)> &callback) {
	if (IsSystemEntry(entry)) {
		return;
	}
	vector<reference<DependencyEntry>> edges;
	ScanSetInternal(transaction, GetLookupProperties(transaction, entry), subjects,
	                [&](DependencyEntry &edge) { edges.push_back(edge); });
	for (auto &edge : edges) {
		if (auto other = LookupEntry(transaction, edge.get())) {
			callback(*other, edge.get().Dependent().flags);
		}
	}
}

catalog_entry_vector_t DependencyManager::OwnedEntries(CatalogTransaction transaction, const CatalogEntry &owner) {
	catalog_entry_vector_t result;
	if (IsSystemEntry(owner)) {
		return result;
	}
	lock_guard<mutex> write_lock(catalog.GetWriteLock());
	ScanSubjects(transaction, GetLookupProperties(transaction, owner), [&](DependencyEntry &dep) {
		if (!dep.Subject().flags.IsOwnership()) {
			return;
		}
		auto entry = LookupEntry(transaction, dep);
		if (entry) {
			result.push_back(*entry);
		}
	});
	return result;
}

catalog_entry_vector_t DependencyManager::FollowingDependents(CatalogTransaction transaction,
                                                              const CatalogEntry &object) {
	catalog_entry_vector_t result;
	if (IsSystemEntry(object)) {
		return result;
	}
	lock_guard<mutex> write_lock(catalog.GetWriteLock());
	ScanDependents(transaction, GetLookupProperties(transaction, object), [&](DependencyEntry &dep) {
		const auto &dependent = dep.Dependent();
		if (!FollowsSubject(dependent.flags) || !dependent.entry.table.empty()) {
			return;
		}
		auto entry = LookupEntry(transaction, dep);
		if (entry) {
			result.push_back(*entry);
		}
	});
	return result;
}

optional_ptr<CatalogEntry> DependencyManager::OwnerOf(CatalogTransaction transaction, CatalogEntry &entry) {
	optional_ptr<CatalogEntry> owner;
	if (IsSystemEntry(entry)) {
		return owner;
	}
	lock_guard<mutex> write_lock(catalog.GetWriteLock());
	ScanDependents(transaction, GetLookupProperties(transaction, entry), [&](DependencyEntry &dep) {
		if (dep.Dependent().flags.IsOwnedBy()) {
			owner = LookupEntry(transaction, dep);
		}
	});
	return owner;
}

void DependencyManager::AddOwnership(CatalogTransaction transaction, CatalogEntry &owner, CatalogEntry &entry) {
	if (IsSystemEntry(entry) || IsSystemEntry(owner)) {
		return;
	}

	// If the owner is already owned by something else, throw an error
	const auto owner_info = GetLookupProperties(transaction, owner);
	ScanDependents(transaction, owner_info, [&](DependencyEntry &dep) {
		if (dep.Dependent().flags.IsOwnedBy()) {
			throw DependencyException("%s can not become the owner, it is already owned by %s", owner.name,
			                          dep.EntryInfo().name);
		}
	});

	// If the entry is the owner of another entry, throw an error
	auto entry_info = GetLookupProperties(transaction, entry);
	ScanSubjects(transaction, entry_info, [&](DependencyEntry &other) {
		auto dependent_entry = LookupEntry(transaction, other);
		if (!dependent_entry) {
			return;
		}
		auto &dep = *dependent_entry;

		auto flags = other.Dependent().flags;
		if (!flags.IsOwnedBy()) {
			return;
		}
		throw DependencyException("%s already owns %s. Cannot have circular dependencies", entry.name, dep.name);
	});

	// If the entry is already owned, throw an error
	ScanDependents(transaction, entry_info, [&](DependencyEntry &other) {
		auto dependent_entry = LookupEntry(transaction, other);
		if (!dependent_entry) {
			return;
		}

		auto &dep = *dependent_entry;
		auto flags = other.Subject().flags;
		if (!flags.IsOwnership()) {
			return;
		}
		if (&dep != &owner) {
			throw DependencyException("%s is already owned by %s", entry.name, dep.name);
		}
	});

	DependencyInfo info {/*dependent = */ DependencyDependent {GetLookupProperties(transaction, owner),
	                                                           DependencyDependentFlags().SetOwnedBy()},
	                     /*subject = */ DependencySubject {GetLookupProperties(transaction, entry),
	                                                       DependencySubjectFlags().SetOwnership(), optional_idx()}};
	CreateDependency(transaction, info);
}

void DependencyManager::RemoveOwnership(CatalogTransaction transaction, CatalogEntry &entry) {
	if (IsSystemEntry(entry)) {
		return;
	}
	vector<DependencyInfo> owners;
	ScanDependents(transaction, GetLookupProperties(transaction, entry), [&](DependencyEntry &dep) {
		if (dep.Dependent().flags.IsOwnedBy()) {
			owners.push_back(DependencyInfo::FromDependent(dep));
		}
	});
	for (auto &owner : owners) {
		RemoveDependency(transaction, owner);
		if (!owner.dependent.flags.IsBlocking()) {
			continue;
		}
		DependencyInfo remaining {DependencyDependent {owner.dependent.entry, DependencyDependentFlags().SetBlocking(),
		                                               owner.dependent.subdependencies},
		                          DependencySubject {owner.subject.entry, DependencySubjectFlags(), optional_idx()}};
		CreateDependency(transaction, remaining);
	}
}

static string FormatString(const MangledEntryName &mangled) {
	auto input = mangled.name.GetIdentifierName();
	for (size_t i = 0; i < input.size(); i++) {
		if (input[i] == '\0') {
			input[i] = '_';
		}
	}
	return input;
}

void DependencyManager::PrintSubjects(CatalogTransaction transaction, const CatalogEntryInfo &info) {
	auto name = MangleName(info);
	Printer::Print(StringUtil::Format("Subjects of %s", FormatString(name)));
	auto subjects = DependencyCatalogSet(Subjects(), info);
	subjects.Scan(transaction, [&](CatalogEntry &dependency) {
		auto &dep = dependency.Cast<DependencyEntry>();
		auto &entry_info = dep.EntryInfo();
		auto type = entry_info.type;
		auto schema = StringUtil::Join(entry_info.schema_path, entry_info.schema_path.size(), ".",
		                               [](const Identifier &id) { return id.GetIdentifierName(); });
		auto name = entry_info.name;
		Printer::Print(StringUtil::Format("Schema: %s | Name: %s | Type: %s | Dependent type: %s | Subject type: %s",
		                                  schema, name, CatalogTypeToString(type), dep.Dependent().flags.ToString(),
		                                  dep.Subject().flags.ToString()));
	});
}

void DependencyManager::PrintDependents(CatalogTransaction transaction, const CatalogEntryInfo &info) {
	auto name = MangleName(info);
	Printer::Print(StringUtil::Format("Dependents of %s", FormatString(name)));
	auto dependents = DependencyCatalogSet(Dependents(), info);
	dependents.Scan(transaction, [&](CatalogEntry &dependent) {
		auto &dep = dependent.Cast<DependencyEntry>();
		auto &entry_info = dep.EntryInfo();
		auto type = entry_info.type;
		auto schema = StringUtil::Join(entry_info.schema_path, entry_info.schema_path.size(), ".",
		                               [](const Identifier &id) { return id.GetIdentifierName(); });
		auto name = entry_info.name;
		Printer::Print(StringUtil::Format("Schema: %s | Name: %s | Type: %s | Dependent type: %s | Subject type: %s",
		                                  schema, name, CatalogTypeToString(type), dep.Dependent().flags.ToString(),
		                                  dep.Subject().flags.ToString()));
	});
}

} // namespace duckdb
