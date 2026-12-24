//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/catalog/catalog_entry/type_catalog_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/catalog/standard_entry.hpp"
#include <absl/synchronization/mutex.h>
#include "iresearch/parser/parsed_data/create_type_info.hpp"
#include "iresearch/catalog/dependency_list.hpp"
#include "iresearch/parser/parsed_data/domain_info.hpp"

#include <functional>

namespace duckdb {

//! A type catalog entry
class TypeCatalogEntry : public StandardEntry {
public:
	static constexpr const CatalogType Type = CatalogType::TYPE_ENTRY;
	static constexpr const char *Name = "type";

public:
	//! Create a TypeCatalogEntry and initialize storage for it
	TypeCatalogEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTypeInfo &info);

	LogicalType user_type;

	//! The constructors that bind type modifiers to this type. Always holds at least one overload - a type that takes
	//! no modifiers has a single constructor that resolves to user_type.
	TypeConstructorSet constructors;

	std::unique_ptr<DomainInfo> domain_info;

public:
	static optional_ptr<TypeCatalogEntry> TryGetDomain(ClientContext &context, const LogicalType &type);
	static bool IsDomain(const LogicalType &type);
	static LogicalType WithoutDomain(const LogicalType &type);
	static LogicalType StripDomains(const LogicalType &type);
	static bool ContainsDomain(const LogicalType &type);
	static void ForEachUserType(const LogicalType &type, const std::function<void(idx_t oid)> &callback);
	static void NameUserTypes(Catalog &catalog, CatalogTransaction transaction, CreateInfo &info);

	using CatalogEntry::AlterEntry;
	std::unique_ptr<CatalogEntry> AlterEntry(ClientContext &context, AlterInfo &info) override;
	std::unique_ptr<CreateInfo> GetInfo() const override;
	std::unique_ptr<CreateInfo> GetInfo(CatalogTransaction transaction) const override;
	std::unique_ptr<CatalogEntry> Copy(ClientContext &context) const override;

	bool IsDomain() const {
		return domain_info != nullptr;
	}
	std::vector<idx_t> GetSubObjectOids() const override;
};
} // namespace duckdb
