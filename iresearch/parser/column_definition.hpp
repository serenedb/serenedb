//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/column_definition.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/types/value.hpp"
#include "iresearch/parser/parsed_expression.hpp"
#include "iresearch/common/enums/compression_type.hpp"
#include "iresearch/catalog/catalog_entry/table_column_type.hpp"
#include "iresearch/catalog/acl.hpp"

namespace duckdb {

struct RenameColumnInfo;
struct RenameTableInfo;

class ColumnDefinition;

//! A column of a table.
class ColumnDefinition {
public:
	DUCKDB_API ColumnDefinition(Identifier name, LogicalType type);
	DUCKDB_API ColumnDefinition(Identifier name, LogicalType type, std::unique_ptr<ParsedExpression> expression,
	                            TableColumnType category);

public:
	//! default_value
	const ParsedExpression &DefaultValue() const;
	ParsedExpression &DefaultValueMutable();
	bool HasDefaultValue() const;
	void SetDefaultValue(std::unique_ptr<ParsedExpression> default_value);
	void SetRemoteDefault(std::string sql);
	Value DefaultSQL() const;

	//! type
	DUCKDB_API const LogicalType &Type() const;
	LogicalType &TypeMutable();
	void SetType(const LogicalType &type);

	//! name
	DUCKDB_API const Identifier &Name() const;
	void SetName(const Identifier &name);

	//! comment
	DUCKDB_API const Value &Comment() const;
	void SetComment(const Value &comment);

	//! tags
	DUCKDB_API const InsertionOrderPreservingMap<std::string> &Tags() const;

	DUCKDB_API const std::vector<AclItem> &Acl() const;
	void SetAcl(std::vector<AclItem> new_acl);

	//! compression_type
	const duckdb::CompressionType &CompressionType() const;
	void SetCompressionType(duckdb::CompressionType compression_type);

	//! compression_level (0 = the codec's or the table's default)
	uint8_t CompressionLevel() const;
	void SetCompressionLevel(uint8_t compression_level);

	//! storage_oid
	const storage_t &StorageOid() const;
	void SetStorageOid(storage_t storage_oid);

	LogicalIndex Logical() const;
	PhysicalIndex Physical() const;

	//! oid
	const column_t &Oid() const;
	void SetOid(column_t oid);

	idx_t CatalogOid() const {
		return catalog_oid;
	}
	void SetCatalogOid(idx_t catalog_oid_p) {
		catalog_oid = catalog_oid_p;
	}

	//! category
	const TableColumnType &Category() const;
	bool HasStorage() const {
		return category != TableColumnType::GENERATED_VIRTUAL;
	}
	bool IsComputed() const {
		return category == TableColumnType::GENERATED_VIRTUAL || category == TableColumnType::GENERATED_STORED;
	}
	DUCKDB_API ColumnDefinition Copy() const;

	std::string ToSQLString() const;

	DUCKDB_API void Serialize(Serializer &serializer) const;
	DUCKDB_API static ColumnDefinition Deserialize(Deserializer &deserializer);

	//===--------------------------------------------------------------------===//
	// Generated Columns (VIRTUAL)
	//===--------------------------------------------------------------------===//

	ParsedExpression &GeneratedExpressionMutable();
	const ParsedExpression &GeneratedExpression() const;
	void ChangeGeneratedExpressionType(const LogicalType &type);
	void GetListOfDependencies(std::vector<std::string> &dependencies) const;

	Identifier GetName() const;

	LogicalType GetType() const;

private:
	//! The name of the entry
	Identifier name;
	//! The type of the column
	LogicalType type;
	//! Compression Type used for this column
	duckdb::CompressionType compression_type = duckdb::CompressionType::COMPRESSION_AUTO;
	//! Level of the compression codec, 0 leaves it to the codec or the table
	uint8_t compression_level = 0;
	//! The category of the column
	TableColumnType category = TableColumnType::STANDARD;
	//! The index of the column in the storage of the table
	storage_t storage_oid = DConstants::INVALID_INDEX;
	//! The index of the column in the table
	idx_t oid = DConstants::INVALID_INDEX;
	//! The stable column id
	idx_t catalog_oid = 0;
	//! The default value of the column (for non-generated columns)
	//! The generated column expression (for generated columns)
	std::unique_ptr<ParsedExpression> expression;
	//! Comment on this column
	Value comment;
	//! Tags on this column
	InsertionOrderPreservingMap<std::string> tags;
	std::vector<AclItem> acl;
};

} // namespace duckdb
