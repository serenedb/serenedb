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

#include "iresearch/shell/shell_docs.hpp"

#include "iresearch/shell/shell_highlight.hpp"
#include "iresearch/shell/shell_state.hpp"
#include "iresearch/utils/containers/reserve.hpp"
#include "linenoise/terminal.hpp"
#ifdef HAVE_LINENOISE
#include <unistd.h>

#include "linenoise/linenoise.hpp"
#endif

#include <algorithm>

namespace duckdb_shell {
namespace {

DocsBackend& Backend() {
  static DocsBackend backend;
  return backend;
}

constexpr duckdb::idx_t kMinWidth = 40;
constexpr duckdb::idx_t kMaxWidth = 100;

bool CanOfferList(ShellState& state) {
#ifdef HAVE_LINENOISE
  return state.rl_version == ReadLineVersion::LINENOISE &&
         state.stdin_is_interactive && state.stdout_is_console &&
         state.out == stdout && state.outfile.empty() &&
         !duckdb::Terminal::IsUnsupportedTerm();
#else
  return false;
#endif
}

void OfferList() {
#ifdef HAVE_LINENOISE
  if (duckdb::Terminal::HasMoreData(STDIN_FILENO) > 0) {
    return;
  }
  for (const char c : std::string(".docs ")) {
    duckdb::KeyPress key;
    key.action = c;
    duckdb::BufferedKeyPresses::BufferKeyPress(key);
  }
  duckdb::BufferedKeyPresses::BufferKeyPress(duckdb::TAB);
#endif
}

}  // namespace

void RegisterDocsBackend(DocsBackend backend) {
  Backend() = std::move(backend);
}

bool DocsCompletions(const char* line, duckdb::idx_t length,
                     duckdb::idx_t& argument_start,
                     std::vector<DocsCompletion>& completions) {
  if (!Backend().run || !Backend().complete) {
    return false;
  }
  const std::string text(line, length);
  static constexpr const char* kPrefixes[] = {".docs ", ".doc "};
  for (auto* prefix : kPrefixes) {
    const std::string marker(prefix);
    if (text.size() < marker.size() ||
        text.compare(0, marker.size(), marker) != 0) {
      continue;
    }
    argument_start = marker.size();
    auto& state = ShellState::Get();
    completions = Backend().complete(text.substr(marker.size()));
    return true;
  }
  return false;
}

MetadataResult ShowDocumentation(ShellState& state,
                                 const std::vector<std::string>& args) {
  if (!Backend().run) {
    state.Print(PrintOutput::STDERR,
                "Documentation is not available in this build.\n");
    return MetadataResult::FAIL;
  }

  DocsRequest request;
  irs::containers::ReserveMore(request.args, args.size() - 1);
  for (duckdb::idx_t i = 1; i < args.size(); i++) {
    request.args.push_back(args[i]);
  }

  request.color = ShellHighlight::IsEnabled() && state.stdout_is_console;
  request.interactive = CanOfferList(state);
  if (state.max_width > 0) {
    request.width = state.max_width;
  } else if (state.stdout_is_console) {
    auto size = duckdb::Terminal::GetTerminalSize();
    auto columns =
      size.ws_col > 2 ? static_cast<duckdb::idx_t>(size.ws_col - 2) : kMinWidth;
    request.width = std::min(std::max(columns, kMinWidth), kMaxWidth);
  }

  std::string rendered;
  const bool ok = Backend().run(request, rendered);
  if (request.interactive && Backend().offered && Backend().offered()) {
    OfferList();
  }
  if (!ok) {
    state.Print(PrintOutput::STDERR, rendered);
    return MetadataResult::FAIL;
  }

  duckdb::idx_t line_count = 0;
  duckdb::idx_t widest = 0;
  for (duckdb::idx_t begin = 0; begin < rendered.size();) {
    auto end = rendered.find('\n', begin);
    if (end == std::string::npos) {
      end = rendered.size();
    }
    widest = std::max(
      widest, ShellState::RenderLength(rendered.c_str() + begin, end - begin));
    line_count++;
    begin = end + 1;
  }

  std::unique_ptr<PagerState> pager;
  if (state.ShouldUsePagerForSize(line_count, widest)) {
    pager = state.SetupPager();
  }
  state.Print(PrintOutput::STDOUT, rendered);
  return MetadataResult::SUCCESS;
}

}  // namespace duckdb_shell
