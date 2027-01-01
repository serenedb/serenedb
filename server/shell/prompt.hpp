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

#include "server/shell/highlight.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {

enum class PromptComponentType {
  LITERAL,
  SQL,
  SET_COLOR,
  SET_INTENSITY,
  SET_HIGHLIGHT_ELEMENT,
  RESET_COLOR,
  SETTING,
};

struct PromptComponent {
  PromptComponentType type;
  PrintColor color;
  std::string literal;
  PrintIntensity intensity;
  HighlightElementType highlight_element;
};

// Supports dynamic prompts
// Example prompt:
// {max_length:40}{color:green}{color:bold}{setting:current_database_and_schema}{color:reset}
// D "
struct Prompt {
 public:
  virtual ~Prompt() = default;

  void ParsePrompt(const std::string& prompt);
  std::string GeneratePrompt(ShellState& state);
  void PrintPrompt(ShellState& state, PrintOutput output);

 protected:
  std::vector<PromptComponent> components;
  optional_idx max_length;

 protected:
  void AddLiteral(const std::string& str);
  void AddComponent(const std::string& bracket_type, const std::string& value);
  std::string HandleColor(const PromptComponent& component);
  virtual bool ParseSetting(const std::string& bracket_type,
                            const std::string& value);
  virtual std::string HandleSetting(ShellState& state,
                                    const PromptComponent& component);
  virtual std::vector<std::string> GetSupportedSettings();
  std::string HandleText(ShellState& state, const std::string& text,
                         idx_t& length);
  std::string ExecuteSQL(ShellState& state, const std::string& query);
  virtual duckdb::Connection& GetConnection(ShellState& state) {
    return *state.conn;
  }
};

}  // namespace duckdb_shell
