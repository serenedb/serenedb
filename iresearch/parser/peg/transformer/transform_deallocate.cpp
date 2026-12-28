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

#include "iresearch/parser/peg/transformer/peg_transformer.hpp"
#include "iresearch/parser/statement/deallocate_statement.hpp"
#include "iresearch/parser/statement/discard_statement.hpp"

namespace duckdb {

std::unique_ptr<SQLStatement>
PEGTransformerFactory::TransformDeallocateStatement(
  PEGTransformer& transformer, const std::optional<bool>& prepare,
  const Identifier& name) {
  return std::make_unique<DeallocateStatement>(name);
}

bool PEGTransformerFactory::TransformDeallocatePrepare(
  PEGTransformer& transformer) {
  return true;
}

Identifier PEGTransformerFactory::TransformDeallocateAll(
  PEGTransformer& transformer) {
  return {};
}

std::unique_ptr<SQLStatement> PEGTransformerFactory::TransformDiscardStatement(
  PEGTransformer& transformer, const DiscardTarget& target) {
  return std::make_unique<DiscardStatement>(target);
}

DiscardTarget PEGTransformerFactory::TransformDiscardAll(
  PEGTransformer& transformer) {
  return DiscardTarget::ALL;
}

DiscardTarget PEGTransformerFactory::TransformDiscardPlans(
  PEGTransformer& transformer) {
  return DiscardTarget::PLANS;
}

DiscardTarget PEGTransformerFactory::TransformDiscardSequences(
  PEGTransformer& transformer) {
  return DiscardTarget::SEQUENCES;
}

DiscardTarget PEGTransformerFactory::TransformDiscardTemp(
  PEGTransformer& transformer) {
  return DiscardTarget::TEMP;
}

}  // namespace duckdb
