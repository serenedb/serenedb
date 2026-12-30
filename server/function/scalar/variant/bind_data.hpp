////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2018-2026 Stichting DuckDB Foundation
///
/// Licensed under the MIT License, the text of which is in
/// resources/licenses/duckdb/LICENSE
///
/// Copyright holder is Stichting DuckDB Foundation
////////////////////////////////////////////////////////////////////////////////

#pragma once

#include <memory>
#include <span>
#include <string>
#include <vector>

#include "iresearch/types/variant/variant.hpp"
#include "server/function/function.hpp"
#include "server/function/scalar_function.hpp"

namespace duckdb {

struct VariantPathBindData : public FunctionData {
 public:
  explicit VariantPathBindData() : FunctionData() {}
  explicit VariantPathBindData(const std::string& input_path);
  explicit VariantPathBindData(std::span<const std::string> input_paths);
  VariantPathBindData(const VariantPathBindData& other) = default;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<VariantPathBindData>(*this);
  }
  bool Equals(const FunctionData& other) const override;

 public:
  std::vector<std::vector<VariantPathComponent>> paths;
};

struct VariantExtractBindData : public FunctionData {
 public:
  explicit VariantExtractBindData(const std::string& str)
    : FunctionData(), component(str) {}
  explicit VariantExtractBindData(uint32_t index);
  VariantExtractBindData(const VariantExtractBindData& other) = default;

 public:
  std::unique_ptr<FunctionData> Copy() const override {
    return std::make_unique<VariantExtractBindData>(*this);
  }
  bool Equals(const FunctionData& other) const override;

 public:
  VariantPathComponent component;
};

struct VariantBindUtils {
  static std::unique_ptr<FunctionData> VariantPathBind(
    BindScalarFunctionInput& input);
};

}  // namespace duckdb
