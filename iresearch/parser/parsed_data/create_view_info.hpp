//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/create_view_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/parser/parsed_data/create_info.hpp"
#include "iresearch/parser/statement/select_statement.hpp"

#include "iresearch/common/enums/view_security_type.hpp"
#include "iresearch/common/identifier.hpp"
namespace duckdb {
class Parser;
class SchemaCatalogEntry;

enum class CreateViewBindingMode { BIND_ON_CREATE, SKIP_BINDING };

struct CreateViewInfo : public CreateInfo {
public:
	CreateViewInfo();
	CreateViewInfo(SchemaCatalogEntry &schema, const Identifier &view_name);
	explicit CreateViewInfo(const QualifiedName &view_name);

public:
	//! View name
	const Identifier &GetViewName() const {
		return qualified_name.Name();
	}
	void SetViewName(Identifier name) {
		qualified_name = qualified_name.WithName(std::move(name));
	}
	//! Aliases of the view
	std::vector<Identifier> aliases;
	//! Return types
	std::vector<LogicalType> types;
	//! Names of the query
	std::vector<Identifier> names;
	//! Comments on columns of the query. Note: vector can be empty when no comments are set
	identifier_map_t<Value> column_comments_map;
	//! The SelectStatement of the view
	std::unique_ptr<SelectStatement> query;
	//! Whether or not to bind the view on create
	CreateViewBindingMode binding_mode = CreateViewBindingMode::BIND_ON_CREATE;
	//! Whether this is a secure view - secure views act as an optimization barrier
	ViewSecurityType security_type = ViewSecurityType::REGULAR_VIEW;
	//! WITH (security_invoker=true) -> the view runs with the caller's privileges;
	//! false (default) is definer rights (the view owner's), matching PostgreSQL.
	bool security_invoker = false;
	bool immutable_indexes = false;
	idx_t rule_oid = 0;
	idx_t row_type_oid = 0;
	std::vector<ColumnAcl> column_acls;

public:
	std::unique_ptr<CreateInfo> Copy() const override;
	std::unique_ptr<AlterInfo> GetAlterInfo() const override;

	static std::vector<Identifier> VisibleNames(std::vector<Identifier> names, const std::vector<Identifier> &aliases);

	//! Gets a bound CreateViewInfo object from a SELECT statement and a view name, schema name, etc
	DUCKDB_API static std::unique_ptr<CreateViewInfo> FromSelect(Parser &parser, std::unique_ptr<CreateViewInfo> info);
	//! Parse a SELECT statement from a SQL string
	DUCKDB_API static std::unique_ptr<SelectStatement> ParseSelect(Parser &parser, std::string_view sql);

	DUCKDB_API void Serialize(Serializer &serializer) const override;
	DUCKDB_API static std::unique_ptr<CreateInfo> Deserialize(Deserializer &deserializer);

	std::string ToString() const override;
};

} // namespace duckdb
