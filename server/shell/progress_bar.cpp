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

#include "server/shell/progress_bar.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_format.h>

#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "iresearch/utils/system/printer.hpp"
#include "server/shell/state.hpp"

namespace duckdb_shell {

using duckdb::OutputStream;
using duckdb::Printer;

enum class ProgressBarPadding {
  NO_PADDING,
};

enum class ProgressBarAlignment {
  LEFT,
  MIDDLE,
  RIGHT,
};

struct ProgressBarPrompt : public Prompt {
 public:
  ProgressBarPrompt(ShellProgressBar& status_bar_p)
    : status_bar(status_bar_p) {}

  ShellProgressBar& status_bar;
  //! Alignment of the status bar relative to the total bar
  ProgressBarAlignment alignment = ProgressBarAlignment::LEFT;
  //! Padding of the content of the status bar
  ProgressBarPadding padding_type = ProgressBarPadding::NO_PADDING;
  //! In case there is padding (i.e. padding_type is not NO_PADDING) - where to
  //! position the content
  ProgressBarAlignment content_alignment = ProgressBarAlignment::LEFT;
  //! Display condition, if any
  std::string does_not_contain;
  //! Minimum render size
  optional_idx min_size;

 public:
  void AddPaddingIfRequired(std::string& text, idx_t& render_length) {
    if (!min_size.IsValid() || render_length >= min_size.GetIndex()) {
      return;
    }
    auto padding_required = min_size.GetIndex() - render_length;
    // need to add at least one space of padding to each side
    idx_t left_padding;
    idx_t right_padding;
    switch (content_alignment) {
      case ProgressBarAlignment::LEFT:
        left_padding = 1;
        right_padding = padding_required - 1;
        break;
      case ProgressBarAlignment::MIDDLE:
        right_padding = padding_required / 2;
        left_padding = padding_required - right_padding;
        break;
      case ProgressBarAlignment::RIGHT:
        left_padding = padding_required - 1;
        right_padding = 1;
        break;
      default:
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INTERNAL_ERROR),
                        ERR_MSG("Unsupported alignment type"));
    }
    text = absl::StrCat(std::string(left_padding, ' '), text,
                        std::string(right_padding, ' '));
    render_length += padding_required;
  }

 protected:
  std::vector<std::string> GetSupportedSettings() override {
    auto supported = Prompt::GetSupportedSettings();
    supported.push_back("progress_bar_percentage");
    supported.push_back("progress_bar");
    supported.push_back("eta");
    return supported;
  }

  bool ParseSetting(const std::string& bracket_type,
                    const std::string& value) override {
    if (bracket_type == "align") {
      if (value == "right") {
        alignment = ProgressBarAlignment::RIGHT;
      } else if (value == "left") {
        alignment = ProgressBarAlignment::LEFT;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported type ", value,
                                " for align: expected left or right"));
      }
      return true;
    }
    if (bracket_type == "content_align") {
      if (value == "right") {
        content_alignment = ProgressBarAlignment::RIGHT;
      } else if (value == "left") {
        content_alignment = ProgressBarAlignment::LEFT;
      } else if (value == "middle") {
        content_alignment = ProgressBarAlignment::MIDDLE;
      } else {
        THROW_SQL_ERROR(ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
                        ERR_MSG("Unsupported type ", value,
                                " for content_align: expected left or right"));
      }
      return true;
    }
    if (bracket_type == "hide_if_contains") {
      // parse condition
      does_not_contain = value;
      return true;
    }
    if (bracket_type == "min_size") {
      min_size = StringUtil::ToUnsigned(value);
      return true;
    }
    return false;
  }

  std::string HandleSetting(ShellState& state,
                            const PromptComponent& component) override {
    if (component.literal == "progress_bar_percentage") {
      return absl::StrCat(status_bar.percentage < 100 ? " " : "",
                          status_bar.percentage < 10 ? " " : "",
                          status_bar.percentage, "%");
    }
    if (component.literal == "progress_bar") {
      return duckdb::TerminalProgressBarDisplay::FormatProgressBar(
        status_bar.display_info, status_bar.percentage);
    }
    if (component.literal == "eta") {
      return duckdb::TerminalProgressBarDisplay::FormatETA(
        status_bar.estimated_remaining_seconds);
    }
    return Prompt::HandleSetting(state, component);
  }

  duckdb::Connection& GetConnection(ShellState&) final {
    if (!status_bar.connection) {
      status_bar.connection = std::make_unique<duckdb::Connection>();
    }
    return *status_bar.connection;
  }
};

ShellProgressBar::ShellProgressBar() {}
ShellProgressBar::~ShellProgressBar() = default;

void ShellProgressBar::AddComponent(const std::string& component_text) {
  auto component = std::make_unique<ProgressBarPrompt>(*this);
  component->ParsePrompt(component_text);
  components.push_back(std::move(component));
}

void ShellProgressBar::ClearComponents() { components.clear(); }

std::string ShellProgressBar::GenerateProgressBar(ShellState& state,
                                                  idx_t terminal_width) {
  std::string lhs;
  std::string rhs;
  idx_t total_render_length = 0;
  for (auto& component : components) {
    auto text = component->GeneratePrompt(state);
    if (!component->does_not_contain.empty()) {
      if (absl::StrContains(text, component->does_not_contain)) {
        continue;
      }
    }
    auto render_length = state.RenderLength(text);
    component->AddPaddingIfRequired(text, render_length);

    if (total_render_length + render_length > terminal_width) {
      // exceeds terminal width - don't stop rendering
      break;
    }
    total_render_length += render_length;
    if (component->alignment == ProgressBarAlignment::LEFT) {
      lhs += text;
    } else {
      rhs += text;
    }
  }
  if (total_render_length < terminal_width) {
    return absl::StrCat(
      lhs, std::string(terminal_width - total_render_length, ' '), rhs);
  }
  return lhs;
}

ShellProgressBarDisplay::ShellProgressBarDisplay() {}

void ShellProgressBarDisplay::Finish() {
  PrintProgressInternal(100, GetElapsedDuration(), true);
  Printer::Flush(OutputStream::STREAM_STDOUT);
}

void ShellProgressBarDisplay::PrintProgressInternal(
  int32_t percentage, double estimated_remaining_seconds, bool is_finished) {
  auto terminal_width = Printer::TerminalWidth();
  std::string result;
  if (previous_terminal_width.IsValid() &&
      terminal_width < previous_terminal_width.GetIndex()) {
    // terminal size got smaller - need to erase more lines
    idx_t line_count =
      (previous_terminal_width.GetIndex() + terminal_width - 1) /
      terminal_width;
    D_ASSERT(line_count > 1);

    for (idx_t i = 1; i < line_count; i++) {
      // go up + clear line until we reach the first line again
      result += "\r\x1b[0K\x1b[1A";
    }
  }
  // clear the current line
  result += "\r\x1b[0K";
  previous_terminal_width = terminal_width;
  if (!is_finished) {
    auto& state = ShellState::Get();
    try {
      state.progress_bar->percentage = percentage;
      state.progress_bar->estimated_remaining_seconds =
        estimated_remaining_seconds;
      result += state.progress_bar->GenerateProgressBar(state, terminal_width);
    } catch (std::exception& ex) {
      result += irs::pg::FullMessage(irs::pg::ToSqlError(ex));
    }
    state.progress_bar->connection.reset();
  }
  Printer::RawPrint(OutputStream::STREAM_STDOUT, result);
}

AgentProgressBarDisplay::AgentProgressBarDisplay() {}

void AgentProgressBarDisplay::Finish() {
  PrintProgressInternal(100, GetElapsedDuration(), true);
}

void AgentProgressBarDisplay::PrintProgressInternal(int32_t percentage,
                                                    double seconds,
                                                    bool is_finished) {
  auto elapsed = GetElapsedDuration();
  if (is_finished) {
    if (last_print_time < 0) {
      // the query finished before we printed anything - stay silent
      return;
    }
    Printer::RawPrint(
      OutputStream::STREAM_STDERR,
      absl::StrFormat("progress: done (elapsed %.1fs)\n", seconds));
    Printer::Flush(OutputStream::STREAM_STDERR);
    return;
  }
  if (last_print_time >= 0 &&
      elapsed - last_print_time < PRINT_INTERVAL_SECONDS) {
    return;
  }
  last_print_time = elapsed;
  const std::string line =
    seconds >= 0 && seconds < 2147483647.0
      ? absl::StrFormat("progress: %d%% (elapsed %.1fs, remaining ~%.1fs)\n",
                        percentage, elapsed, seconds)
      : absl::StrFormat("progress: %d%% (elapsed %.1fs)\n", percentage,
                        elapsed);
  Printer::RawPrint(OutputStream::STREAM_STDERR, line);
  Printer::Flush(OutputStream::STREAM_STDERR);
}

}  // namespace duckdb_shell
