////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2026 SereneDB GmbH, Berlin, Germany
///
/// Licensed under the Apache License, Version 2.0 (the "License");
/// you may not use this file except in compliance with the License.
/// You may obtain a copy of the License at
///
///     http://www.apache.org/licenses/LICENSE-2.0
///
/// Unless required by applicable law or agreed to in writing, software
/// distributed under the License is distributed on an "AS IS" BASIS,
/// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
/// See the License for the specific language governing permissions and
/// limitations under the License.
///
/// Copyright holder is SereneDB GmbH, Berlin, Germany
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <absl/synchronization/mutex.h>

#include <memory>

#include "iresearch/common/reference_map.hpp"
#include "iresearch/transaction/transaction.hpp"
#include "iresearch/transaction/transaction_manager.hpp"

namespace duckdb {

// Every statement the driver runs commits on its own, so a transaction here
// holds nothing.
class AdbcTransactionManager final : public TransactionManager {
 public:
  using TransactionManager::TransactionManager;

  Transaction& StartTransaction(ClientContext& context) final;
  ErrorData CommitTransaction(ClientContext& context,
                              Transaction& transaction) final;
  void RollbackTransaction(Transaction& transaction) final;
  void Checkpoint(ClientContext&, bool) final {}

 private:
  absl::Mutex _mutex;
  reference_map_t<Transaction, std::unique_ptr<Transaction>> _transactions
    ABSL_GUARDED_BY(_mutex);
};

}  // namespace duckdb
