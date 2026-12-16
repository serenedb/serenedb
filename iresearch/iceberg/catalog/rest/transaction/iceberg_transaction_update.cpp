#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction_update.hpp"
#include "iresearch/iceberg/catalog/rest/transaction/iceberg_transaction.hpp"

namespace duckdb {

IcebergTransactionAlterUpdate::IcebergTransactionAlterUpdate(IcebergTransaction &transaction)
    : transaction(transaction) {
}
IcebergTransactionAlterUpdate::~IcebergTransactionAlterUpdate() {
}

IcebergTable &IcebergTransactionAlterUpdate::GetOrInitializeTable(const IcebergTable &table) {
	auto table_key = table.GetTableKey();
	auto it = updated_tables.find(table_key);
	if (it == updated_tables.end()) {
		auto state = transaction.GetLatestTableState(table_key);
		auto &transaction_state = state ? *state : transaction.GetOrCreateTransactionTableState(table);
		auto &updated_table = transaction_state.GetOrCreateTransactionInfo(transaction);
		it = updated_tables.emplace(table_key, updated_table).first;
		transaction.VerifyAlterUpdateAtomicity(*this);
	}
	auto &result = it->second.get();
	transaction.SetLatestTableState(table_key, IcebergTableStatus::ALIVE);
	return result;
}

bool IcebergTransactionAlterUpdate::HasUpdates() const {
	for (auto &it : updated_tables) {
		auto &table = it.second.get();
		if (table.HasTransactionUpdates()) {
			return true;
		}
	}
	return false;
}

IcebergTable &IcebergTransactionAlterUpdate::CreateTable(const std::string &table_key, IcebergTable &&table) {
	auto &state = transaction.SetTransactionTableState(table_key, std::move(table), IcebergTableStatus::ALIVE);
	auto &created_table = state.GetInfo();
	auto emplace_res = updated_tables.emplace(table_key, created_table);
	if (!emplace_res.second) {
		THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR), ERR_MSG("Table ", table_key, " was already created somehow?"));
	}
	transaction.VerifyAlterUpdateAtomicity(*this);
	return created_table;
}

IcebergTransactionDeleteUpdate::IcebergTransactionDeleteUpdate(IcebergTransaction &transaction, IcebergTable &table)
    : transaction(transaction), deleted_table(table) {
}
IcebergTransactionDeleteUpdate::~IcebergTransactionDeleteUpdate() {
}

IcebergTransactionRenameUpdate::IcebergTransactionRenameUpdate(IcebergTransaction &transaction, IcebergTable &table,
                                                               IcebergTable &new_table, const std::string &new_name)
    : transaction(transaction), table(table), new_table(new_table), new_name(new_name) {
}
IcebergTransactionRenameUpdate::~IcebergTransactionRenameUpdate() {
}

} // namespace duckdb
