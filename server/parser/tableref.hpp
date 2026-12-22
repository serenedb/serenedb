//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/parser/tree_delete.hpp"
#include "iresearch/utils/basics.hpp"
#include "iresearch/types/identifier.hpp"
#include "iresearch/utils/optional_idx.hpp"
#include "iresearch/utils/error/query_location.hpp"
#include "server/parser/tableref_type.hpp"
#include "server/parser/parsed_data/sample_options.hpp"
#include "server/session/external_dependencies.hpp"

namespace duckdb {

//! Represents a generic expression that returns a table.
class TableRef {
public:
	static constexpr const TableReferenceType TYPE = TableReferenceType::INVALID;

public:
	explicit TableRef(TableReferenceType type) : type(type) {
	}
	virtual ~TableRef() {
	}

	TableReferenceType type;
	Identifier alias;
	//! Sample options (if any)
	std::unique_ptr<SampleOptions> sample;
	//! The source location in the query (if any)
	QueryLocation query_location;
	//! External dependencies of this table function
	std::shared_ptr<ExternalDependency> external_dependency;
	//! Aliases for the column names
	std::vector<Identifier> column_name_alias;

public:
	QueryLocation GetQueryLocation() const {
		return query_location;
	}

	//! Convert the object to a string
	virtual std::string ToString() const = 0;

	virtual bool Equals(const TableRef &other) const;
	static bool Equals(const std::unique_ptr<TableRef> &left, const std::unique_ptr<TableRef> &right);

	virtual std::unique_ptr<TableRef> Copy() = 0;

	//! Copy the properties of this table ref to the target
	void CopyProperties(TableRef &target) const;

	virtual void Serialize(Serializer &serializer) const;
	static std::unique_ptr<TableRef> Deserialize(Deserializer &deserializer);

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
			throw InternalException("Failed to cast constraint to type - constraint type mismatch");
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
			throw InternalException("Failed to cast constraint to type - constraint type mismatch");
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	std::string BaseToString(std::string result, const std::vector<Identifier> &column_name_alias) const;
	std::string AliasToString(const std::vector<Identifier> &column_name_alias) const;
	std::string SampleToString() const;
};
} // namespace duckdb
