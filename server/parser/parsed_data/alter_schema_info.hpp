//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/parsed_data/alter_schema_info.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/parsed_data/alter_info.hpp"
#include "server/parser/parsed_expression.hpp"
#include "iresearch/utils/containers/case_insensitive_map.hpp"

namespace duckdb {

enum class AlterSchemaType : uint8_t {
	INVALID = 0,
	SET_SCHEMA_OPTIONS = 1,
	RESET_SCHEMA_OPTIONS = 2,
	RENAME_SCHEMA = 200
};

//! The qualified name uses the same layout as CreateSchemaInfo: [catalog, parent_schemas..., schema, <empty name>]
struct AlterSchemaInfo : public AlterInfo {
public:
	AlterSchemaInfo(AlterSchemaType alter_schema_type, const AlterEntryData &data);
	~AlterSchemaInfo() override;

	AlterSchemaType alter_schema_type;

public:
	//! The catalog the schema lives in (empty if the path carries no catalog component)
	const Identifier &SchemaCatalog() const;
	//! The full schema path (parent schemas followed by the altered schema), excluding the catalog
	std::vector<Identifier> SchemaPath() const;

	CatalogType GetCatalogType() const override;

	static std::unique_ptr<AlterInfo> Deserialize(Deserializer &deserializer);

protected:
	explicit AlterSchemaInfo(AlterSchemaType alter_schema_type);

	void Serialize(Serializer &serializer) const override;
	std::string QualifiedSchemaToString() const;
};

//===--------------------------------------------------------------------===//
// SetSchemaOptionsInfo
//===--------------------------------------------------------------------===//
struct SetSchemaOptionsInfo : public AlterSchemaInfo {
	SetSchemaOptionsInfo(const AlterEntryData &data, case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options);
	~SetSchemaOptionsInfo() override;

	case_insensitive_map_t<std::unique_ptr<ParsedExpression>> options;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterSchemaInfo> Deserialize(Deserializer &deserializer);

private:
	SetSchemaOptionsInfo();
};

//===--------------------------------------------------------------------===//
// ResetSchemaOptionsInfo
//===--------------------------------------------------------------------===//
struct ResetSchemaOptionsInfo : public AlterSchemaInfo {
	ResetSchemaOptionsInfo(const AlterEntryData &data, identifier_set_t options);
	~ResetSchemaOptionsInfo() override;

	identifier_set_t options;

public:
	std::unique_ptr<AlterInfo> Copy() const override;
	std::string ToString() const override;

	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterSchemaInfo> Deserialize(Deserializer &deserializer);

private:
	ResetSchemaOptionsInfo();
};

struct RenameSchemaInfo : public RenameEntryInfo<RenameSchemaInfo, AlterSchemaInfo, AlterSchemaType::RENAME_SCHEMA> {
	using RenameEntryInfo::RenameEntryInfo;

public:
	std::string ToString() const override;
	void Serialize(Serializer &serializer) const override;
	static std::unique_ptr<AlterSchemaInfo> Deserialize(Deserializer &deserializer);

private:
	RenameSchemaInfo() = default;
};

} // namespace duckdb
