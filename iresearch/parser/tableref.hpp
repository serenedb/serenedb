//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/parser/tableref.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/common/common.hpp"
#include "iresearch/common/identifier.hpp"
#include "iresearch/common/optional_idx.hpp"
#include "iresearch/common/query_location.hpp"
#include "iresearch/common/enums/tableref_type.hpp"
#include "iresearch/parser/parsed_data/sample_options.hpp"
#include "iresearch/main/external_dependencies.hpp"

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
	unique_ptr<SampleOptions> sample;
	//! The source location in the query (if any)
	QueryLocation query_location;
	//! External dependencies of this table function
	shared_ptr<ExternalDependency> external_dependency;
	//! Aliases for the column names
	vector<Identifier> column_name_alias;

public:
	//! Convert the object to a string
	virtual string ToString() const = 0;

	virtual bool Equals(const TableRef &other) const;
	static bool Equals(const unique_ptr<TableRef> &left, const unique_ptr<TableRef> &right);

	virtual unique_ptr<TableRef> Copy() = 0;

	//! Copy the properties of this table ref to the target
	void CopyProperties(TableRef &target) const;

	virtual void Serialize(Serializer &serializer) const;
	static unique_ptr<TableRef> Deserialize(Deserializer &deserializer);

public:
	template <class TARGET>
	TARGET &Cast() {
		if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast constraint to type - constraint type mismatch"));
		}
		return reinterpret_cast<TARGET &>(*this);
	}

	template <class TARGET>
	const TARGET &Cast() const {
		if (type != TARGET::TYPE && TARGET::TYPE != TableReferenceType::INVALID) {
			THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
			                ERR_MSG("Failed to cast constraint to type - constraint type mismatch"));
		}
		return reinterpret_cast<const TARGET &>(*this);
	}

protected:
	string BaseToString(string result, const vector<Identifier> &column_name_alias) const;
	string AliasToString(const vector<Identifier> &column_name_alias) const;
	string SampleToString() const;
};
} // namespace duckdb
