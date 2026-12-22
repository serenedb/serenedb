//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_transaction_manager.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "server/remote/common/transaction_manager.hpp"

#include "server/remote/postgres/storage/catalog.hpp"
#include "server/remote/postgres/storage/transaction.hpp"

namespace duckdb {

using PostgresTransactionManager = dbconnector::storage::TransactionManager<PostgresCatalog, PostgresTransaction>;

} // namespace duckdb
