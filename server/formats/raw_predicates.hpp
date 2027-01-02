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

#include <span>
#include <vector>

#include "iresearch/types/expression_type.hpp"
#include "iresearch/utils/constants.hpp"
#include "iresearch/utils/helper.hpp"

namespace duckdb {

class Expression;
struct LikeMatcher;
struct LikeSegment;

enum class RawPredicateKind : uint8_t {
  COMPARE,
  IS_NULL,
  IS_NOT_NULL,
  LIKE,
  NOT_LIKE,
};

struct RawPredicate {
  RawPredicateKind kind;
  ExpressionType compare = ExpressionType::INVALID;
  bool anchored_start = false;
  bool anchored_end = false;
  std::vector<std::string> values;
  std::shared_ptr<const LikeMatcher> like;
};

bool CollectRawPattern(const Expression& expr, bool negated,
                       std::vector<RawPredicate>& out);
bool CollectRawPredicates(const Expression& expr, bool string_column,
                          std::vector<RawPredicate>& out);
struct PatternNeedles {
  std::vector<std::shared_ptr<const LikeMatcher>> likes;
  std::vector<const LikeSegment*> segments;
  bool prefix = false;
  bool negated = false;
  bool decides = false;
};

PatternNeedles FindNeedles(const Expression& expr);

bool RawPasses(std::span<const RawPredicate> predicates, const char* value,
               idx_t size, bool null);

class RawContains {
 public:
  explicit RawContains(std::shared_ptr<const LikeMatcher> like_p)
    : like(std::move(like_p)) {}

  static std::shared_ptr<RawContains> TryCreate(
    std::span<const RawPredicate> predicates);

  const LikeSegment& Needle() const;
  idx_t Find(const char* base, const uint32_t* starts, const uint32_t* ends,
             idx_t count, uint32_t* matches) const;

 private:
  const std::shared_ptr<const LikeMatcher> like;
};

}  // namespace duckdb
