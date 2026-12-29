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

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/parser/peg/transformer/transformer.hpp"

namespace duckdb {
namespace {

[[noreturn]] void ThrowStatistics() {
  THROW_SQL_ERROR(ERR_CODE(ERRCODE_FEATURE_NOT_SUPPORTED),
                  ERR_MSG("extended statistics are not supported"));
}

}  // namespace

std::unique_ptr<CreateInfo>
PEGTransformerFactory::TransformCreateStatisticsStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowStatistics();
}

std::unique_ptr<AlterInfo> PEGTransformerFactory::TransformAlterStatisticsStmt(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowStatistics();
}

DropInfo PEGTransformerFactory::TransformDropStatistics(
  PEGTransformer& transformer, ParseResult& parse_result) {
  ThrowStatistics();
}

}  // namespace duckdb
