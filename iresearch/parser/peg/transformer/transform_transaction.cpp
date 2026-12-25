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

#include "iresearch/parser/parsed_data/transaction_info.hpp"
#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/transaction_statement.hpp"

namespace duckdb {

bool PEGTransformerFactory::TransformStartKeyword(PEGTransformer&) {
  return true;
}

bool PEGTransformerFactory::TransformBeginKeyword(PEGTransformer&) {
  return false;
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformBeginTransaction(
  PEGTransformer&, const bool& start_or_begin, const bool&,
  const std::optional<TransactionInfo>& modes) {
  auto info = modes.value_or(TransactionInfo{});
  info.type = TransactionType::BEGIN_TRANSACTION;
  info.start = start_or_begin;
  return std::make_unique<TransactionStatement>(info);
}

bool PEGTransformerFactory::TransformChainClause(PEGTransformer&,
                                                 const bool& chain_or_no_chain) {
  return chain_or_no_chain;
}

bool PEGTransformerFactory::TransformNoChain(PEGTransformer&) { return false; }

bool PEGTransformerFactory::TransformChain(PEGTransformer&) { return true; }

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformCommitTransaction(
  PEGTransformer&, const bool&, const std::optional<bool>& chain_clause) {
  return std::make_unique<TransactionStatement>(TransactionInfo{
    .type = TransactionType::COMMIT, .chain = chain_clause.value_or(false)});
}

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformRollbackTransaction(PEGTransformer&,
                                                    const bool&,
                                                    const std::optional<bool>&
                                                      chain_clause) {
  return std::make_unique<TransactionStatement>(TransactionInfo{
    .type = TransactionType::ROLLBACK, .chain = chain_clause.value_or(false)});
}

TransactionInfo PEGTransformerFactory::TransformTransactionModes(
  PEGTransformer&, const TransactionInfo& first,
  const std::optional<std::vector<TransactionInfo>>& others) {
  auto modes = first;
  if (!others) {
    return modes;
  }
  for (const auto& mode : *others) {
    if (mode.isolation_level !=
        TransactionIsolationLevel::TRANSACTION_DEFAULT_ISOLATION) {
      modes.isolation_level = mode.isolation_level;
    }
    if (mode.modifier !=
        TransactionModifierType::TRANSACTION_DEFAULT_MODIFIER) {
      modes.modifier = mode.modifier;
    }
    if (mode.deferrable) {
      modes.deferrable = mode.deferrable;
    }
  }
  return modes;
}

TransactionInfo PEGTransformerFactory::TransformNextTransactionMode(
  PEGTransformer&, const bool&, const TransactionInfo& mode) {
  return mode;
}

TransactionInfo PEGTransformerFactory::TransformIsolationLevelClause(
  PEGTransformer&, const TransactionIsolationLevel& isolation_level) {
  return {.isolation_level = isolation_level};
}

TransactionIsolationLevel PEGTransformerFactory::TransformReadCommitted(
  PEGTransformer&) {
  return TransactionIsolationLevel::READ_COMMITTED;
}

TransactionIsolationLevel PEGTransformerFactory::TransformReadUncommitted(
  PEGTransformer&) {
  return TransactionIsolationLevel::READ_UNCOMMITTED;
}

TransactionIsolationLevel PEGTransformerFactory::TransformRepeatableRead(
  PEGTransformer&) {
  return TransactionIsolationLevel::REPEATABLE_READ;
}

TransactionIsolationLevel PEGTransformerFactory::TransformSerializable(
  PEGTransformer&) {
  return TransactionIsolationLevel::SERIALIZABLE;
}

TransactionInfo PEGTransformerFactory::TransformReadOnly(PEGTransformer&) {
  return {.modifier = TransactionModifierType::TRANSACTION_READ_ONLY};
}

TransactionInfo PEGTransformerFactory::TransformReadWrite(PEGTransformer&) {
  return {.modifier = TransactionModifierType::TRANSACTION_READ_WRITE};
}

TransactionInfo PEGTransformerFactory::TransformDeferrable(PEGTransformer&) {
  return {.deferrable = true};
}

TransactionInfo PEGTransformerFactory::TransformNotDeferrable(PEGTransformer&) {
  return {.deferrable = false};
}

}  // namespace duckdb
