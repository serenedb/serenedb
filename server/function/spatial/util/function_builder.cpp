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

#include "server/function/spatial/util/function_builder.hpp"

#include <absl/strings/ascii.h>
#include <absl/strings/str_replace.h>

namespace duckdb {

std::string FunctionBuilder::RemoveIndentAndTrailingWhitespace(
  const char* ptr) {
  // Replace all tabs with 4 spaces in ptr
  const auto tmp = absl::StrReplaceAll(ptr, {{"\t", "    "}});

  auto text = tmp.c_str();

  std::string result;
  // Skip any empty first newlines if present
  while (*text == '\n') {
    text++;
  }

  // Track indent length
  auto indent_start = text;
  while (absl::ascii_isspace(*text) && *text != '\n') {
    text++;
  }
  auto indent_len = text - indent_start;
  while (*text) {
    result += *text;
    if (*text++ == '\n') {
      // Remove all indentation, but only if it matches the first line's
      // indentation
      bool matched_indent = true;
      for (auto i = 0; i < indent_len; i++) {
        if (*text != indent_start[i]) {
          matched_indent = false;
          break;
        }
      }
      if (matched_indent) {
        auto remaining_indent = indent_len;
        while (*text && remaining_indent > 0) {
          text++;
          remaining_indent--;
        }
      }
    }
  }

  // Also remove any trailing whitespace
  result.erase(result.find_last_not_of(" \n\r\t") + 1);
  return result;
}

void FunctionBuilder::Register(BuiltinFunctions& loader,
                               ScalarFunctionBuilder& builder) {
  auto& definition = loader.AddFunction(std::move(builder.set));
  for (auto& description : builder.descriptions) {
    description.description =
      description.description.empty()
        ? builder.default_description
        : RemoveIndentAndTrailingWhitespace(description.description.c_str());
    if (description.examples.empty()) {
      description.examples.push_back(builder.default_example);
    } else {
      for (auto& example : description.examples) {
        example = RemoveIndentAndTrailingWhitespace(example.c_str());
      }
    }
    description.categories = {builder.category};
    definition.descriptions.push_back(std::move(description));
  }
}

void FunctionBuilder::Register(BuiltinFunctions& loader,
                               AggregateFunctionBuilder& builder) {
  loader.AddFunction(std::move(builder.set))
    .descriptions.push_back({
      .description =
        RemoveIndentAndTrailingWhitespace(builder.description.c_str()),
      .examples = {RemoveIndentAndTrailingWhitespace(builder.example.c_str())},
      .categories = {std::move(builder.category)},
    });
}

void FunctionBuilder::RegisterMacro(BuiltinFunctions& loader,
                                    const BuiltinMacro& macro,
                                    const char* description,
                                    const char* example) {
  loader.AddMacro(macro).description = {
    .description = RemoveIndentAndTrailingWhitespace(description),
    .examples = {RemoveIndentAndTrailingWhitespace(example)},
  };
}

void FunctionBuilder::RegisterTable(BuiltinFunctions& loader,
                                    TableFunctionSet functions,
                                    const char* description,
                                    const char* example) {
  loader.AddFunction(std::move(functions))
    .descriptions.push_back({
      .description = RemoveIndentAndTrailingWhitespace(description),
      .examples = {RemoveIndentAndTrailingWhitespace(example)},
    });
}

}  // namespace duckdb
