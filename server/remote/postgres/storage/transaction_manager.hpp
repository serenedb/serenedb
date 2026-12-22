//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "iresearch/database_connector/storage/transaction_manager.hpp"

#include "iresearch/postgres/storage/postgres_catalog.hpp"
#include "iresearch/postgres/storage/postgres_transaction.hpp"

namespace duckdb {

using PostgresTransactionManager = dbconnector::storage::TransactionManager<PostgresCatalog, PostgresTransaction>;

} // namespace duckdb
