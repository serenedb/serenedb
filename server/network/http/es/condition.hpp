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

#include <compare>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace sdb::network::http::es {

// A condition on the rows of an index, as SQL that depends on the statement.
// Its parts are known by their place: names and values come from the client, so
// nothing can be found in the SQL again.
class Condition {
 public:
  enum class Use : uint8_t {
    // Only selects.
    Filter,
    // Selects without the index where the column is faster.
    Scan,
    // Reads the scores.
    Score,
  };

  // Every row.
  Condition() = default;
  explicit Condition(std::string sql) : _sql{std::move(sql)} {}

  static Condition None();
  // sql is there only for the use.
  static Condition Only(Use use, std::string_view sql);
  static Condition All(const std::vector<Condition>& conditions);
  static Condition Any(const std::vector<Condition>& options);

  template<typename... Parts>
  static Condition Cat(const Parts&... parts) {
    Condition out;
    (out.Append(parts), ...);
    return out;
  }

  void Append(std::string_view sql) { _sql += sql; }
  void Append(const Condition& condition);

  bool MatchesAll() const { return _sql.empty(); }
  bool MatchesNone() const;

  std::string Sql(Use use) const;
  // The same without what is only there for the use.
  Condition Without(Use use) const;

  // The index answers it without scoring it.
  Condition Hidden() const;
  // The index can't answer it whole and must not score it in part.
  Condition OnColumns() const;

  // Whether the index scores a part of it, and whether such a part is an option
  // of several: a row that another option selects then has no score from it.
  bool Scores() const;
  bool ScoresOption() const { return _scores_option; }

  auto operator<=>(const Condition&) const = default;

 private:
  struct Part {
    size_t begin;
    size_t end;
    Use use;

    auto operator<=>(const Part&) const = default;
  };

  std::string _sql;
  std::vector<Part> _parts;
  bool _scores_option = false;
};

}  // namespace sdb::network::http::es
