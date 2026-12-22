#pragma once

#include <variant>

#include "iresearch/utils/constants.hpp"
#include <string>
#include "iresearch/utils/containers/case_insensitive_map.hpp"
#include "server/remote/iceberg/catalog/table.hpp"

namespace duckdb {

class IcebergTransaction;

//! Update a table with a regular alter
struct IcebergTransactionAlterUpdate {
public:
	IcebergTransactionAlterUpdate(IcebergTransaction &transaction);
	~IcebergTransactionAlterUpdate();

public:
	IcebergTable &CreateTable(const std::string &table_key, IcebergTable &&table);
	IcebergTable &GetOrInitializeTable(const IcebergTable &table);
	bool HasUpdates() const;

public:
	IcebergTransaction &transaction;
	//! All the tables touched in this atomic block
	irs::containers::NodeHashMap<std::string, std::reference_wrapper<IcebergTable>> updated_tables;
};

//! Drop a table
struct IcebergTransactionDeleteUpdate {
public:
	IcebergTransactionDeleteUpdate(IcebergTransaction &transaction, IcebergTable &table);
	~IcebergTransactionDeleteUpdate();

public:
	IcebergTransaction &transaction;
	std::reference_wrapper<IcebergTable> deleted_table;
};

//! Rename a table
struct IcebergTransactionRenameUpdate {
public:
	IcebergTransactionRenameUpdate(IcebergTransaction &transaction, IcebergTable &table, IcebergTable &new_table,
	                               const std::string &new_name);
	~IcebergTransactionRenameUpdate();

public:
	IcebergTransaction &transaction;
	std::reference_wrapper<IcebergTable> table;
	std::reference_wrapper<IcebergTable> new_table;
	std::string new_name;
};

using IcebergTransactionUpdate = std::variant<std::monostate, IcebergTransactionAlterUpdate,
                                              IcebergTransactionDeleteUpdate, IcebergTransactionRenameUpdate>;

} // namespace duckdb
