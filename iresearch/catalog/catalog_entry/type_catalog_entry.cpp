#include "iresearch/catalog/catalog.hpp"
#include "iresearch/catalog/catalog_entry/type_catalog_entry.hpp"
#include "iresearch/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "iresearch/common/exception.hpp"
#include "iresearch/common/extension_type_info.hpp"
#include "iresearch/common/limits.hpp"
#include "iresearch/main/attached_database.hpp"
#include "iresearch/parser/keyword_helper.hpp"

#include <absl/strings/str_cat.h>

#include <algorithm>

namespace duckdb {

constexpr const char *TypeCatalogEntry::Name;

TypeCatalogEntry::TypeCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info)
    : StandardEntry(CatalogType::TYPE_ENTRY, schema, catalog, info.GetTypeName(),
                    AssignPostgresOid(catalog, info.internal, info.oid, 2)),
      user_type(info.type), constructors(info.constructors) {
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
	this->extension_name = info.extension_name;
	this->dependencies = info.dependencies;
	this->comment = info.comment;
	this->tags = info.tags;
	this->permissions = info.permissions;
	const bool postgres = catalog.Compatibility() == SqlCompatibility::POSTGRES;
	if (postgres && !internal && user_type.id() == LogicalTypeId::ENUM && !user_type.HasAlias()) {
		user_type = user_type.WithAlias(name.GetIdentifierName());
	}
	if (postgres && !internal) {
		auto extension_info = user_type.HasExtensionInfo() ? std::make_unique<ExtensionTypeInfo>(*user_type.GetExtensionInfo())
		                                                   : std::make_unique<ExtensionTypeInfo>();
		extension_info->properties[ExtensionTypeInfo::CATALOG_OID_PROPERTY] = Value::UBIGINT(oid);
		user_type = user_type.WithExtensionInfo(std::move(extension_info));
	}
}

std::unique_ptr<CatalogEntry> TypeCatalogEntry::Copy(ClientContext &context) const {
	auto info_copy = GetInfo();
	auto &cast_info = info_copy->Cast<CreateTypeInfo>();
	cast_info.oid = oid;
	auto result = std::make_unique<TypeCatalogEntry>(catalog, ParentSchema(context), cast_info);
	return std::move(result);
}

std::unique_ptr<CreateInfo> TypeCatalogEntry::GetInfo() const {
	auto result = std::make_unique<CreateTypeInfo>();
	result->SetQualifiedName(GetQualifiedName(name));
	result->type = user_type;
	result->extension_name = extension_name;
	result->dependencies = dependencies;
	result->comment = comment;
	result->tags = tags;
	result->permissions = permissions;
	result->constructors = constructors;
	return std::move(result);
}

std::string TypeCatalogEntry::ToSQL() const {
	// Strip off the potential alias so ToString doesn't just output the alias
	auto user_type_copy = user_type.WithAlias("");
	D_ASSERT(user_type_copy.GetAlias().empty());

	return absl::StrCat("CREATE TYPE ", SQLIdentifier::ToString(name), " AS ", user_type_copy.ToString(), ";");
}

} // namespace duckdb
