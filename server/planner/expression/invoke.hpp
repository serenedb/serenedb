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

#include <memory>
#include <vector>

#include "iresearch/types/name/identifier.hpp"
#include "server/planner/expression/expression.hpp"

namespace duckdb {

class ClientContext;

//! Calls `invoke` with a body that counts the parameters from the last one, and
//! the captures after them
std::unique_ptr<Expression> BindInvoke(
  ClientContext& context, std::shared_ptr<Expression> body,
  std::vector<Identifier> names,
  std::vector<std::unique_ptr<Expression>> parameters,
  std::vector<std::unique_ptr<Expression>> captures);

//! A value that an expression computes once, however often it reads it
class OnceComputed {
 public:
  OnceComputed(Identifier name, std::unique_ptr<Expression> value);

  std::unique_ptr<Expression> Read() const;
  //! The body with the value it reads
  std::unique_ptr<Expression> In(ClientContext& context,
                                 std::unique_ptr<Expression> body) &&;

 private:
  Identifier _name;
  std::unique_ptr<Expression> _value;
  // A copy would compute it again, or can't be made
  bool _is_shared;
};

}  // namespace duckdb
