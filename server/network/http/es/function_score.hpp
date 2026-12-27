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

#include <absl/functional/function_ref.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "network/http/es/json_value.hpp"

namespace sdb::network::http::es {

// How far the value of a field is from the origin, as SQL, and where the score
// has fallen to the decay.
struct Decay {
  std::string distance;
  double scale = 0;
  double decay = 0.5;
};

// What the functions need to know of the index, as SQL.
struct FunctionFields {
  // The condition of a filter, empty = all documents.
  absl::FunctionRef<std::string(JsonValue)> filter;
  // The value of a field, as a number if asked for. Empty = not mapped.
  absl::FunctionRef<std::string(std::string_view, bool number)> value;
  absl::FunctionRef<Decay(std::string_view, JsonValue)> decay;
};

// The functions of a function_score query, and how they change a score.
class FunctionScore {
 public:
  // False if the parameter isn't one of these.
  bool Read(std::string_view key, JsonValue value,
            const FunctionFields& fields);

  bool Empty() const { return _functions.empty(); }
  bool ReplacesScore() const { return _boost_mode == BoostMode::Replace; }

  // The new score of a document that had the given one.
  std::string Sql(std::string_view score) const;

 private:
  enum class ScoreMode : uint8_t {
    Multiply,
    Sum,
    Avg,
    First,
    Max,
    Min,
  };
  enum class BoostMode : uint8_t {
    Multiply,
    Replace,
    Sum,
    Avg,
    Max,
    Min,
  };

  struct Function {
    std::string filter;
    std::string value;  // empty = the weight alone
    std::optional<double> weight;
  };

  static bool ReadFunction(std::string_view key, JsonValue value,
                           const FunctionFields& fields, Function& out);
  std::string Factor() const;

  std::vector<Function> _functions;
  std::string _single;  // the function that stands without a list
  bool _list = false;
  ScoreMode _score_mode = ScoreMode::Multiply;
  BoostMode _boost_mode = BoostMode::Multiply;
  std::optional<double> _max_boost;
};

}  // namespace sdb::network::http::es
