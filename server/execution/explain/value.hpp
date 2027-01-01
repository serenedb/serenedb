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
#include <vector>

#include "iresearch/utils/containers/insertion_order_preserving_map.hpp"

namespace duckdb {

struct ExplainNode;

//! A single operator-info ("extra info") value: either a plain string or a
//! structured tree. Implicitly constructible from strings so existing
//! `result["key"] = "value"` producers work unchanged. Copies are cheap - the
//! structured tree is shared and immutable once attached.
class ExplainValue {
 public:
  ExplainValue() = default;
  ExplainValue(std::string scalar_p)
    : scalar(std::move(scalar_p)) {  // NOLINT: allow implicit conversion
  }
  ExplainValue(const char* scalar_p)
    : scalar(scalar_p) {  // NOLINT: allow implicit conversion
  }
  explicit ExplainValue(ExplainNode node);

  //! A duration, formatted like an operator's timing
  static ExplainValue Timing(double seconds);
  static ExplainValue Section(ExplainNode node);

  bool IsStructured() const { return structured != nullptr; }
  bool IsSection() const { return section; }
  bool IsTiming() const { return timing; }
  const std::string& Scalar() const { return scalar; }
  const ExplainNode& Structured() const { return *structured; }
  bool empty() const {  // NOLINT: match stl API
    return !structured && scalar.empty();
  }
  //! Flatten to an indented multi-line string (for renderers without
  //! nested-value support)
  std::string ToString() const;

 private:
  std::string scalar;
  std::shared_ptr<ExplainNode> structured;
  bool section = false;
  bool timing = false;
};

//! A structured operator-info value: a labeled tree with attributes per node.
//! Producers (ParamsToString / table function to_string callbacks) can attach
//! one instead of a pre-rendered string; each renderer then renders it natively
//! (nested boxes in text, nested objects in JSON) or falls back to the indented
//! flat form from ExplainValue::ToString.
struct ExplainNode {
  ExplainNode() = default;
  explicit ExplainNode(std::string label_p) : label(std::move(label_p)) {}

  std::string label;
  InsertionOrderPreservingMap<ExplainValue> attributes;
  std::vector<ExplainNode> children;
};

InsertionOrderPreservingMap<ExplainValue> ToExplainValues(
  InsertionOrderPreservingMap<std::string> params);

}  // namespace duckdb
