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

#include "network/http/es/condition.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>

namespace sdb::network::http::es {
namespace {

constexpr std::string_view kAll = "TRUE";
constexpr std::string_view kNone = "FALSE";

void Join(Condition& out, std::string_view with, const Condition& condition) {
  out.Append(out.MatchesAll() ? "(" : with);
  out.Append(condition);
  out.Append(")");
}

}  // namespace

Condition Condition::None() { return Condition{std::string{kNone}}; }

Condition Condition::Only(Use use, std::string_view sql) {
  Condition out{std::string{sql}};
  out._parts.emplace_back(0, sql.size(), use);
  return out;
}

Condition Condition::All(const std::vector<Condition>& conditions) {
  Condition out;
  for (const auto& condition : conditions) {
    if (!condition.MatchesAll()) {
      Join(out, " AND (", condition);
    }
  }
  return out;
}

Condition Condition::Any(const std::vector<Condition>& options) {
  Condition out;
  for (const auto& option : options) {
    Join(out, " OR (", option);
  }
  out._scores_option |= options.size() > 1 && out.Scores();
  return out;
}

void Condition::Append(const Condition& condition) {
  if (condition.MatchesAll()) {
    Append(kAll);
    return;
  }
  const auto at = _sql.size();
  _sql += condition._sql;
  for (const auto& [begin, end, use] : condition._parts) {
    _parts.emplace_back(at + begin, at + end, use);
  }
  _scores_option |= condition._scores_option;
}

bool Condition::MatchesNone() const { return _sql == kNone; }

std::string Condition::Sql(Use use) const {
  if (MatchesAll()) {
    return std::string{kAll};
  }
  std::string out;
  out.reserve(_sql.size());
  size_t at = 0;
  for (const auto& part : _parts) {
    if (part.use != use) {
      out.append(_sql, at, part.begin - at);
      at = part.end;
    }
  }
  out.append(_sql, at);
  return out;
}

Condition Condition::Without(Use use) const {
  Condition out;
  size_t at = 0;
  for (const auto& part : _parts) {
    out._sql.append(_sql, at, part.begin - at);
    at = part.end;
    if (part.use != use) {
      const auto begin = out._sql.size();
      out._sql.append(_sql, part.begin, part.end - part.begin);
      out._parts.emplace_back(begin, out._sql.size(), part.use);
    }
  }
  out._sql.append(_sql, at);
  out._scores_option = _scores_option && use != Use::Score;
  return out;
}

Condition Condition::Hidden() const {
  return Cat("(", *this, ")", Only(Use::Score, "::score(NULL)"));
}

Condition Condition::OnColumns() const {
  return Cat("(", Without(Use::Score), ")", Only(Use::Score, " IS TRUE"));
}

bool Condition::Scores() const {
  return absl::c_any_of(
    _parts, [](const Part& part) { return part.use == Use::Score; });
}

}  // namespace sdb::network::http::es
