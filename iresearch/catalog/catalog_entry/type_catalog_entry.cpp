#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/common/type_visitor.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/main/database_manager.hpp"
#include "iresearch/parser/expression/type_expression.hpp"
#include "iresearch/parser/parsed_data/alter_domain_info.hpp"
#include "iresearch/parser/parsed_data/create_macro_info.hpp"
#include "iresearch/parser/parsed_data/create_table_info.hpp"
#include "iresearch/planner/binder.hpp"
#include "iresearch/main/database.hpp"

#include <absl/algorithm/container.h>

#include <algorithm>

namespace duckdb {

constexpr const char *TypeCatalogEntry::Name;

TypeCatalogEntry::TypeCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info)
    : StandardEntry(CatalogType::TYPE_ENTRY, schema, catalog, info.GetTypeName(),
                    AssignPostgresOid(catalog, info.internal, info.oid, 2)),
      user_type(info.type), constructors(info.constructors),
      domain_info(info.domain_info ? info.domain_info->Copy() : nullptr) {
	if (constructors.functions.empty()) {
		// a type without constructors takes no modifiers and always resolves to its own type
		constructors.AddFunction(TypeConstructor::Identity(name));
	}
	constructors.SetName(name);
	constructors.ApplyToFunctions([&](TypeConstructor &constructor) {
		constructor.SetName(name);
		constructor.SetCatalogName(catalog.GetAttached().GetName());
		constructor.SetSchemaName(schema.name);
	});
	this->temporary = info.temporary;
	this->internal = info.internal;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	const bool postgres = catalog.Compatibility() == SqlCompatibility::POSTGRES;
	if (domain_info) {
		auto &oids = catalog.GetDatabase().GetDatabaseManager();
		for (auto &constraint : domain_info->constraints) {
			if (constraint->oid) {
				oids.ClaimOid(constraint->oid);
			} else if (postgres && !internal) {
				constraint->oid = oids.NextOid();
			}
		}
	}
	if (postgres && !internal && user_type.id() == LogicalTypeId::ENUM && !user_type.HasAlias()) {
		user_type = user_type.WithAlias(name.GetIdentifierName());
	}
	if (postgres && !internal) {
		auto extension_info = user_type.HasExtensionInfo() ? std::make_unique<ExtensionTypeInfo>(*user_type.GetExtensionInfo())
		                                                   : std::make_unique<ExtensionTypeInfo>();
		if (domain_info && ExtensionTypeInfo::GetCatalogOid(user_type) != oid) {
			auto base = ExtensionTypeInfo::GetBaseOid(user_type);
			if (!base.IsValid()) {
				base = ExtensionTypeInfo::GetCatalogOid(user_type);
			}
			extension_info->properties[ExtensionTypeInfo::BASE_OID_PROPERTY] =
			    Value::UBIGINT(base.IsValid() ? base.GetIndex() : 0);
		}
		extension_info->properties[ExtensionTypeInfo::CATALOG_OID_PROPERTY] = Value::UBIGINT(oid);
		user_type = user_type.WithExtensionInfo(std::move(extension_info));
	}
}

static optional_ptr<CatalogEntry> LookupOwner(ClientContext &context, Catalog &catalog, idx_t oid) {
	return catalog.LookupOwner(catalog.GetCatalogTransaction(context), oid);
}

optional_ptr<TypeCatalogEntry> TypeCatalogEntry::TryGetDomain(ClientContext &context, const LogicalType &type) {
	auto oid = ExtensionTypeInfo::GetCatalogOid(type);
	if (!IsDomain(type) || !oid.IsValid()) {
		return nullptr;
	}
	auto &manager = DatabaseManager::Get(context);
	auto current = manager.GetDatabase(context, DatabaseManager::TryGetDefaultDatabase(context));
	optional_ptr<CatalogEntry> entry;
	if (current && !current->ForeignServer().IsValid()) {
		entry = LookupOwner(context, current->GetCatalog(), oid.GetIndex());
	}
	if (!entry) {
		for (auto &database : manager.GetDatabases(context)) {
			if (database.get() == current.get() || database->ForeignServer().IsValid()) {
				continue;
			}
			entry = LookupOwner(context, database->GetCatalog(), oid.GetIndex());
			if (entry) {
				break;
			}
		}
	}
	if (!entry || entry->type != CatalogType::TYPE_ENTRY || !entry->Cast<TypeCatalogEntry>().IsDomain()) {
		return nullptr;
	}
	return entry->Cast<TypeCatalogEntry>();
}

namespace {

LogicalType WithCatalogOid(const LogicalType &type, idx_t oid) {
	auto info = std::make_unique<ExtensionTypeInfo>(*type.GetExtensionInfo());
	info->properties.erase(ExtensionTypeInfo::BASE_OID_PROPERTY);
	if (oid) {
		info->properties[ExtensionTypeInfo::CATALOG_OID_PROPERTY] = Value::UBIGINT(oid);
	} else {
		info->properties.erase(ExtensionTypeInfo::CATALOG_OID_PROPERTY);
	}
	if (info->properties.empty() && info->modifiers.empty()) {
		return type.WithExtensionInfo(nullptr);
	}
	return type.WithExtensionInfo(std::move(info));
}

} // namespace

LogicalType TypeCatalogEntry::WithoutDomain(const LogicalType &type) {
	auto base = ExtensionTypeInfo::GetBaseOid(type);
	return base.IsValid() ? WithCatalogOid(type, base.GetIndex()) : type;
}

LogicalType TypeCatalogEntry::StripDomains(const LogicalType &type) {
	if (!ContainsDomain(type)) {
		return type;
	}
	return TypeVisitor::VisitReplace(type, [](const LogicalType &element) { return WithoutDomain(element); });
}

bool TypeCatalogEntry::IsDomain(const LogicalType &type) {
	return ExtensionTypeInfo::GetBaseOid(type).IsValid();
}

bool TypeCatalogEntry::ContainsDomain(const LogicalType &type) {
	return TypeVisitor::Contains(type, [](const LogicalType &element) { return IsDomain(element); });
}

void TypeCatalogEntry::ForEachUserType(const LogicalType &type, const std::function<void(idx_t oid)> &callback) {
	if (auto oid = ExtensionTypeInfo::GetCatalogOid(type); oid.IsValid()) {
		callback(oid.GetIndex());
		return;
	}
	switch (type.id()) {
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE:
		for (auto &child : StructType::GetChildTypes(type)) {
			ForEachUserType(child.second, callback);
		}
		break;
	case LogicalTypeId::UNION:
		for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
			ForEachUserType(UnionType::GetMemberType(type, i), callback);
		}
		break;
	case LogicalTypeId::LIST:
		ForEachUserType(ListType::GetChildType(type), callback);
		break;
	case LogicalTypeId::ARRAY:
		ForEachUserType(ArrayType::GetChildType(type), callback);
		break;
	case LogicalTypeId::MAP:
		ForEachUserType(MapType::KeyType(type), callback);
		ForEachUserType(MapType::ValueType(type), callback);
		break;
	default:
		break;
	}
}

static auto HasConstraintName(const std::string &constraint_name) {
	return [&constraint_name](const std::unique_ptr<Constraint> &constraint) {
		return constraint->constraint_name == constraint_name;
	};
}

std::unique_ptr<CatalogEntry> TypeCatalogEntry::AlterEntry(ClientContext &context, AlterInfo &info) {
	if (info.type != AlterType::ALTER_DOMAIN) {
		return CatalogEntry::AlterEntry(context, info);
	}
	D_ASSERT(IsDomain());

	auto &alter = info.Cast<AlterDomainInfo>();
	if (alter.alter_domain_type == AlterDomainType::RENAME) {
		return CatalogEntry::AlterEntry(context, info);
	}
	auto info_copy = GetInfo();
	auto &type_info = info_copy->Cast<CreateTypeInfo>();
	type_info.oid = oid;
	auto &result_domain_info = type_info.domain_info;
	optional_ptr<Constraint> added;
	switch (alter.alter_domain_type) {
	case AlterDomainType::SET_DEFAULT:
		result_domain_info->default_value = alter.default_value->Copy();
		break;
	case AlterDomainType::DROP_DEFAULT:
		result_domain_info->default_value.reset();
		break;
	case AlterDomainType::DROP_NOT_NULL:
		std::erase_if(result_domain_info->constraints, [](const std::unique_ptr<Constraint> &constraint) {
			return constraint->type == ConstraintType::NOT_NULL;
		});
		break;
	case AlterDomainType::ADD_CONSTRAINT: {
		auto &constraints = result_domain_info->constraints;
		constraints.push_back(alter.constraint->Copy());
		added = constraints.back().get();
		break;
	}
	case AlterDomainType::DROP_CONSTRAINT: {
		auto &constraints = result_domain_info->constraints;
		auto removed = std::erase_if(constraints, HasConstraintName(alter.constraint_name));
		if (removed == 0 && !alter.constraint_if_exists) {
			throw CatalogException("constraint \"%s\" of domain \"%s\" does not exist", alter.constraint_name,
			                       name.GetIdentifierName());
		}
		break;
	}
	case AlterDomainType::RENAME_CONSTRAINT: {
		auto &constraints = result_domain_info->constraints;
		auto it = std::find_if(constraints.begin(), constraints.end(), HasConstraintName(alter.constraint_name));
		if (it == constraints.end()) {
			throw CatalogException("constraint \"%s\" of domain \"%s\" does not exist", alter.constraint_name,
			                       name.GetIdentifierName());
		}
		if (std::any_of(constraints.begin(), constraints.end(), HasConstraintName(alter.new_constraint_name))) {
			throw CatalogException("constraint \"%s\" for domain \"%s\" already exists", alter.new_constraint_name,
			                       name.GetIdentifierName());
		}
		(*it)->constraint_name = alter.new_constraint_name;
		break;
	}
	case AlterDomainType::RENAME:
		throw InternalException("ALTER DOMAIN RENAME is handled by CatalogEntry::AlterEntry");
	}

	if (info.bind_mode != AlterBindMode::SKIP_BINDING) {
		type_info.dependencies = LogicalDependencyList();
		Binder::CreateBinder(context)->BindDomainInfo(ParentSchema(context), name, *result_domain_info,
		                                              WithoutDomain(user_type), type_info.dependencies);
	}

	auto result = std::make_unique<TypeCatalogEntry>(catalog, ParentSchema(context), type_info);
	if (added) {
		auto &constraints = result->domain_info->constraints;
		auto it = std::find_if(constraints.begin(), constraints.end(), HasConstraintName(added->constraint_name));
		D_ASSERT(it != constraints.end());
		alter.constraint->constraint_name = (*it)->constraint_name;
		alter.constraint->oid = (*it)->oid;
	}
	return std::move(result);
}

std::unique_ptr<CreateInfo> TypeCatalogEntry::GetInfo() const {
	auto result = std::make_unique<CreateTypeInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->type = user_type;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	result->constructors = constructors;
	result->domain_info = domain_info ? domain_info->Copy() : nullptr;
	return std::move(result);
}

std::unique_ptr<CreateInfo> TypeCatalogEntry::GetInfo(CatalogTransaction transaction) const {
	auto result = GetInfo();
	auto &info = result->Cast<CreateTypeInfo>();
	if (domain_info) {
		optional_ptr<CatalogEntry> base;
		if (domain_info->base_domain_oid) {
			base = catalog.LookupOwner(transaction, domain_info->base_domain_oid);
		}
		const auto base_collation =
		    base ? StringType::GetCollation(base->Cast<TypeCatalogEntry>().user_type) : std::string_view();
		if (const auto collation = StringType::GetCollation(user_type); collation != base_collation) {
			info.collation = std::string(collation);
		}
		info.type = base ? WithCatalogOid(user_type, base->oid) : WithoutDomain(user_type);
		if (!base && info.type.id() == LogicalTypeId::VARCHAR && !info.type.HasAlias()) {
			info.type = LogicalType::VARCHAR;
		}
	} else if (user_type.HasExtensionInfo()) {
		info.type = WithCatalogOid(user_type, 0);
	}
	NameUserTypes(catalog, transaction, info);
	return result;
}

void TypeCatalogEntry::NameUserTypes(Catalog &catalog, CatalogTransaction transaction, CreateInfo &info) {
	const auto named = [&](const LogicalType &type) {
		TypeExpression::NamesByOid names;
		ForEachUserType(type, [&](idx_t oid) {
			auto entry = catalog.LookupOwner(transaction, oid);
			if (entry && !entry->internal) {
				names.emplace(oid, entry->Cast<StandardEntry>().GetQualifiedName(entry->name));
			}
		});
		return names.empty() || !TypeExpression::CanRepresent(type)
		           ? type
		           : LogicalType::UNBOUND(TypeExpression::FromLogicalType(type, names));
	};
	switch (info.type) {
	case CatalogType::TABLE_ENTRY: {
		auto &columns = info.Cast<CreateTableInfo>().columns;
		for (idx_t i = 0; i < columns.LogicalColumnCount(); i++) {
			auto &column = columns.GetColumnMutable(LogicalIndex(i));
			column.SetType(named(column.Type()));
		}
		break;
	}
	case CatalogType::TYPE_ENTRY: {
		auto &type = info.Cast<CreateTypeInfo>().type;
		type = named(type);
		break;
	}
	case CatalogType::MACRO_ENTRY:
	case CatalogType::TABLE_MACRO_ENTRY:
		for (auto &macro : info.Cast<CreateMacroInfo>().macros) {
			absl::c_transform(macro->types, macro->types.begin(), named);
			absl::c_transform(macro->return_types, macro->return_types.begin(), named);
		}
		break;
	default:
		break;
	}
}

std::unique_ptr<CatalogEntry> TypeCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateTypeInfo>();
	cast_info.oid = oid;
	auto result = std::make_unique<TypeCatalogEntry>(catalog, ParentSchema(context), cast_info);
	return std::move(result);
}

std::vector<idx_t> TypeCatalogEntry::GetSubObjectOids() const {
	if (!domain_info) {
		return {};
	}
	const auto &constraints = domain_info->constraints;
	std::vector<idx_t> constraint_oids;
	constraint_oids.reserve(constraints.size());
	for (const auto &constraint : constraints) {
		if (constraint->oid != 0) {
			constraint_oids.push_back(constraint->oid);
		}
	}
	return constraint_oids;
}

} // namespace duckdb
