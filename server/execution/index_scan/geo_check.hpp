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
#include <string>

#include "iresearch/runtime/client_context.hpp"
#include "iresearch/search/filters/geo.hpp"
#include "iresearch/types/logical_type.hpp"
#include "server/planner/expression/expression.hpp"

namespace sdb::connector {

class GeoPredicateCheck final : public irs::GeoCheck {
 public:
  GeoPredicateCheck(duckdb::ClientContext& context, duckdb::LogicalType stored,
                    std::unique_ptr<duckdb::Expression> matches,
                    std::string description);

  std::unique_ptr<Worker> Start() const final;
  bool Equals(const irs::GeoCheck& other) const final;

  const duckdb::Expression& Matches() const noexcept { return *_matches; }
  const std::string& Description() const noexcept { return _description; }

 private:
  duckdb::ClientContext& _context;
  duckdb::LogicalType _stored;
  std::unique_ptr<duckdb::Expression> _matches;
  std::string _description;
};

}  // namespace sdb::connector
