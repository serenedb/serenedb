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

#include "iresearch/main/client_context.hpp"
#include "iresearch/parser/parser.hpp"

namespace duckdb {

Parser::Parser(ClientContext& context) : Parser{context.GetParserOptions()} {}

Parser::Parser(ClientContext& context, IdentifierCaseMode identifier_case_mode)
  : Parser{context} {
  options.identifier_case_mode = identifier_case_mode;
}

}  // namespace duckdb
