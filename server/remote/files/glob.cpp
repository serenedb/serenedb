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

#include "server/remote/files/glob.hpp"

#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_split.h>

#include <algorithm>

#include "iresearch/parallel/task_executor.hpp"
#include "iresearch/parallel/task_scheduler.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/log/logger.hpp"
#include "iresearch/utils/containers/flat_hash_set.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/data.hpp"
#include "iresearch/utils/error/exception.hpp"
#include "iresearch/utils/string/glob.hpp"
#include "server/function/scalar/string/string_common.hpp"
#include "server/remote/files/settings.hpp"

namespace irs::httpfs {
namespace {

bool Throttled(const std::exception_ptr& error) {
  try {
    std::rethrow_exception(error);
  } catch (const std::exception& ex) {
    duckdb::ErrorData data{ex};
    auto status = data.ExtraInfo().find("status_code");
    return status != data.ExtraInfo().end() &&
           (status->second == "429" || status->second == "503");
  } catch (...) {
    return false;
  }
}

void Interrupt(duckdb::optional_ptr<duckdb::ClientContext> context) {
  if (context && context->IsInterrupted()) {
    throw duckdb::InterruptException();
  }
}

}  // namespace

std::vector<std::string_view> SplitPath(std::string_view path) {
  return absl::StrSplit(path, '/', absl::SkipEmpty{});
}

bool MatchGlob(std::span<const std::string_view> key,
               std::span<const std::string_view> pattern, bool prefix) {
  if (key.empty() && prefix) {
    return true;
  }
  while (!key.empty() && !pattern.empty()) {
    if (pattern.front() == "**") {
      if (pattern.size() == 1) {
        return true;
      }
      pattern = pattern.subspan(1);
      for (; !key.empty(); key = key.subspan(1)) {
        if (MatchGlob(key, pattern, prefix)) {
          return true;
        }
      }
      return prefix;
    }
    if (!duckdb::Glob(key.front().data(), key.front().size(),
                      pattern.front().data(), pattern.front().size())) {
      return false;
    }
    key = key.subspan(1);
    pattern = pattern.subspan(1);
  }
  if (!pattern.empty() && prefix) {
    return true;
  }
  return key.empty() && pattern.empty();
}

duckdb::OpenFileInfo Describe(std::string path, const Listed& object) {
  duckdb::OpenFileInfo file{std::move(path)};
  auto info = std::make_shared<duckdb::ExtendedOpenFileInfo>();
  info->directory = false;
  info->last_modified = object.last_modified;
  if (!object.etag.empty()) {
    info->etag = object.etag;
  }
  info->file_size = object.size;
  file.extended_info = std::move(info);
  return file;
}

class ListingGlob::Task final : public duckdb::BaseExecutorTask {
 public:
  Task(duckdb::TaskExecutor& executor, const ListingGlob& glob,
       const Entry& entry, Result& result)
    : BaseExecutorTask{executor}, _glob{glob}, _entry{entry}, _result{result} {}

  void ExecuteTask() final {
    try {
      _result.page = _glob.List(_entry.file.path, true, _entry.prefix->token);
    } catch (...) {
      _result.error = std::current_exception();
    }
  }

 private:
  const ListingGlob& _glob;
  const Entry& _entry;
  Result& _result;
};

ListingGlob::ListingGlob(ListTarget target, std::string pattern,
                         duckdb::optional_ptr<duckdb::FileOpener> opener)
  : LazyMultiFileList{duckdb::FileOpener::TryGetClientContext(opener)},
    _target{std::move(target)},
    _pattern{std::move(pattern)},
    _max_concurrency{std::max<uint64_t>(
      Setting<uint64_t>(opener, "s3_list_concurrency", kListConcurrency), 1)} {
  _parts = SplitPath(_pattern);
  _shared = _pattern.substr(0, _pattern.find_first_of("*[\\"));
  _recursive = Setting(opener, "s3_allow_recursive_globbing", true);
}

bool ListingGlob::ExpandNextPath() const {
  if (_finished) {
    return false;
  }
  if (_entries.empty()) {
    ScanTop();
  } else if (_entries.back().prefix) {
    ScanPrefix();
  }
  std::vector<duckdb::OpenFileInfo> files;
  while (!_entries.empty() && !_entries.back().prefix) {
    files.push_back(std::move(_entries.back().file));
    _entries.pop_back();
  }
  if (_token.empty() && _entries.empty()) {
    _finished = true;
  }
  Emit(files);
  return true;
}

double ListingGlob::ListedShare() const {
  const auto total = _listed + _pending + (_token.empty() ? 0 : 1);
  return total == 0 ? 0 : _listed / total;
}

uint64_t ListingGlob::Concurrency() const {
  auto client = context;
  const auto threads =
    client ? duckdb::TaskScheduler::QueryAsyncThreads(*client) + 1 : 1;
  return std::min<uint64_t>(threads, _max_concurrency);
}

ListPage ListingGlob::List(std::string_view prefix, bool delimited,
                           std::string_view token) const {
  Interrupt(context);
  ListPage page;
  _target.store->List(prefix, delimited, token, 0, page);
  return page;
}

void ListingGlob::Append(ListPage& page, double weight) const {
  const auto start = _entries.size();
  for (auto& object : page.objects) {
    if (!object.key.empty() && object.key.back() == '/') {
      continue;
    }
    _entries.push_back({Describe(std::move(object.key), object), nullptr});
  }
  const auto files_end = _entries.size();
  for (auto& prefix : page.prefixes) {
    const auto parts = SplitPath(prefix);
    if (MatchGlob(parts, _parts, true)) {
      _entries.push_back(
        {duckdb::OpenFileInfo{std::move(prefix)}, std::make_unique<Prefix>()});
    }
  }
  const auto prefixes = _entries.size() - files_end;
  const bool has_files = files_end != start || prefixes == 0;
  weight /= static_cast<double>(prefixes + (has_files ? 1 : 0));
  _listed += has_files ? weight : 0;
  _pending += weight * static_cast<double>(prefixes);
  for (auto i = files_end; i != _entries.size(); ++i) {
    _entries[i].weight = weight;
  }
  std::sort(_entries.begin() + static_cast<ptrdiff_t>(start), _entries.end(),
            [](const Entry& lhs, const Entry& rhs) {
              return lhs.file.path > rhs.file.path;
            });
}

void ListingGlob::Adapt(std::span<const Result> results) const {
  bool throttled = false;
  for (const auto& result : results) {
    throttled |=
      result.error ? Throttled(result.error) : result.page.throttled > 0;
  }
  const auto previous = _window;
  _window = throttled ? std::max<uint64_t>(_window / 2, 1)
                      : std::min<uint64_t>(_window + 1, Concurrency());
  if (_window < previous && context) {
    DUCKDB_LOG_WARNING(*context,
                       "Throttled listing requests for glob \"%s%s\" - "
                       "reducing concurrent list requests from %llu to %llu",
                       _target.base, _pattern,
                       static_cast<unsigned long long>(previous),
                       static_cast<unsigned long long>(_window));
  }
}

void ListingGlob::Prefetch(uint64_t limit) const {
  if (_window == 0) {
    _window = Concurrency();
  }
  const auto window = std::min(_window, limit);
  const auto available = window > _prefetched ? window - _prefetched : 1;
  std::vector<size_t> pending;
  for (auto i = _entries.size(); i > 0 && pending.size() < available; --i) {
    const auto& prefix = _entries[i - 1].prefix;
    if (prefix && !prefix->result) {
      pending.push_back(i - 1);
    }
  }
  SDB_ASSERT(!pending.empty());
  std::vector<Result> results(pending.size());
  if (pending.size() == 1) {
    const auto& entry = _entries[pending[0]];
    results[0].page = List(entry.file.path, true, entry.prefix->token);
  } else {
    auto client = context;
    duckdb::TaskExecutor executor{*client, duckdb::TaskSchedulerType::ASYNC};
    for (size_t i = 0; i != pending.size(); ++i) {
      executor.ScheduleTask(std::make_unique<Task>(
        executor, *this, _entries[pending[i]], results[i]));
    }
    executor.WorkOnTasks();
  }
  Adapt(results);
  for (size_t i = 0; i != pending.size(); ++i) {
    _entries[pending[i]].prefix->result = std::move(results[i]);
  }
  _prefetched += pending.size();
}

void ListingGlob::ScanPrefix() const {
  auto& prefix = *_entries.back().prefix;
  if (!prefix.result) {
    Prefetch(Concurrency());
  }
  if (prefix.result->error && !prefix.reissued &&
      Throttled(prefix.result->error)) {
    prefix.reissued = true;
    prefix.result.reset();
    --_prefetched;
    Prefetch(1);
  }
  if (prefix.result->error) {
    std::rethrow_exception(prefix.result->error);
  }
  auto entry = std::move(_entries.back());
  _entries.pop_back();
  --_prefetched;
  const auto weight = entry.weight;
  auto page = std::move(entry.prefix->result->page);
  if (page.token.empty()) {
    _pending -= weight;
  } else {
    entry.prefix->token = std::move(page.token);
    entry.prefix->result.reset();
    _entries.push_back(std::move(entry));
  }
  Append(page, weight);
}

bool ListingGlob::Dense(const ListPage& page) const {
  containers::FlatHashSet<std::string_view> directories;
  size_t files = 0;
  for (const auto& object : page.objects) {
    if (!object.key.empty() && object.key.back() == '/') {
      continue;
    }
    ++files;
    const auto slash = object.key.rfind('/');
    directories.insert(slash == std::string::npos
                         ? std::string_view{}
                         : std::string_view{object.key}.substr(0, slash + 1));
  }
  if (directories.size() * 100 < files) {
    return true;
  }
  return files != 0 && directories.size() * 1000 <= files * Concurrency();
}

void ListingGlob::ScanTop() const {
  auto page = List(_shared, _mode == Mode::Hierarchical, _token);
  if (_mode == Mode::Unknown && _recursive && !page.token.empty()) {
    if (Dense(page)) {
      page = List(_shared, true, _token);
      _mode = Mode::Hierarchical;
    } else {
      _mode = Mode::Listing;
    }
  }
  _token = std::move(page.token);
  Append(page, 1);
}

void ListingGlob::Emit(std::span<duckdb::OpenFileInfo> files) const {
  for (auto& file : files) {
    const auto parts = SplitPath(file.path);
    if (!MatchGlob(parts, _parts, false)) {
      continue;
    }
    file.path = absl::StrCat(_target.base, file.path, _target.suffix);
    _target.store->Annotate(file);
    expanded_files.push_back(std::move(file));
  }
}

bool ListDirectory(Store& store, std::string_view prefix, bool recursive,
                   bool markers,
                   duckdb::optional_ptr<duckdb::FileOpener> opener,
                   const std::function<void(duckdb::OpenFileInfo&)>& callback) {
  const auto context = duckdb::FileOpener::TryGetClientContext(opener);
  auto child = [&](std::string_view key) {
    if (!absl::StartsWith(key, prefix)) {
      throw duckdb::IOException(
        "Malformed list response for \"%s\": \"%s\" is not below it",
        store.Display(prefix), std::string{key});
    }
    return std::string{key.substr(prefix.size())};
  };
  bool listed = false;
  std::string token;
  ListPage page;
  do {
    Interrupt(context);
    store.List(prefix, !recursive, token, 0, page);
    for (auto& object : page.objects) {
      if (!markers && !object.key.empty() && object.key.back() == '/') {
        continue;
      }
      auto file = Describe(child(object.key), object);
      store.Annotate(file);
      listed = true;
      callback(file);
    }
    for (const auto& common : page.prefixes) {
      auto name = child(common);
      while (!name.empty() && name.back() == '/') {
        name.pop_back();
      }
      if (name.empty()) {
        continue;
      }
      duckdb::OpenFileInfo directory{std::move(name)};
      directory.extended_info =
        std::make_shared<duckdb::ExtendedOpenFileInfo>();
      directory.extended_info->directory = true;
      listed = true;
      callback(directory);
    }
    token = std::move(page.token);
  } while (!token.empty());
  return listed;
}

}  // namespace irs::httpfs
