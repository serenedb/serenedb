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

#include "iresearch/utils/system/driver_loader.hpp"

#include <dlfcn.h>
#include <link.h>
#if __has_feature(memory_sanitizer)
#include <sanitizer/msan_interface.h>
#endif

#include <absl/algorithm/container.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>
#include <absl/strings/str_split.h>
#include <absl/synchronization/mutex.h>

#include <cstdlib>
#include <filesystem>
#include <memory>
#include <vector>

#include "iresearch/utils/containers/node_hash_map.hpp"
#include "iresearch/utils/debug/assert.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"

namespace irs {
namespace {

struct Candidate {
  std::string path;
  std::string source;
  std::string error;
};

struct Request {
  std::vector<Candidate> candidates;
  bool pinned = false;
};

struct LoadedDriver {
  std::unique_ptr<const DriverLibrary> library;
  std::string version;
  bool initialized = false;
};

struct Registry {
  absl::Mutex mutex{absl::kConstInit};
  containers::NodeHashMap<std::string, LoadedDriver> libraries;
};

Registry& GetRegistry() {
  static Registry gRegistry;
  return gRegistry;
}

void AppendExpanded(const DriverSpec& spec, std::string_view path,
                    std::string_view source,
                    std::vector<Candidate>& candidates) {
  std::error_code ec;
  if (std::filesystem::is_directory(path, ec)) {
    for (const auto name : spec.default_filenames) {
      candidates.emplace_back((std::filesystem::path{path} / name).string(),
                              std::string{source});
    }
  } else {
    candidates.emplace_back(std::string{path}, std::string{source});
  }
}

Request ResolveRequest(const DriverSpec& spec,
                       std::string_view configured_path) {
  Request request;
  if (!configured_path.empty()) {
    std::error_code ec;
    if (!std::filesystem::is_directory(configured_path, ec)) {
      request.pinned = true;
      request.candidates.emplace_back(std::string{configured_path},
                                      "the configured path");
      return request;
    }
    AppendExpanded(spec, configured_path, "the configured path",
                   request.candidates);
  }
  if (!spec.env_var.empty()) {
    const char* env = std::getenv(std::string{spec.env_var}.c_str());
    if (env && *env) {
      for (const auto path :
           absl::StrSplit(env, absl::ByChar(':'), absl::SkipEmpty{})) {
        AppendExpanded(spec, path, spec.env_var, request.candidates);
      }
    }
  }
  for (const auto& directory : spec.search_directories) {
    for (const auto name : spec.default_filenames) {
      request.candidates.emplace_back(
        (std::filesystem::path{directory} / name).string(),
        "the driver directories");
    }
  }
  for (const auto name : spec.default_filenames) {
    request.candidates.emplace_back(std::string{name}, "the default search");
  }
  return request;
}

std::string ResolvedPath(void* handle, std::string_view requested) {
  link_map* map = nullptr;
  if (::dlinfo(handle, RTLD_DI_LINKMAP, &map) == 0 && map) {
#if __has_feature(memory_sanitizer)
    __msan_unpoison(map, sizeof(*map));
    __msan_unpoison_string(map->l_name);
#endif
    if (*map->l_name) {
      return map->l_name;
    }
  }
  return std::string{requested};
}

bool SamePath(std::string_view loaded, std::span<const Candidate> requested) {
  std::error_code ec;
  const auto loaded_canonical = std::filesystem::weakly_canonical(loaded, ec);
  for (const auto& candidate : requested) {
    if (candidate.path == loaded) {
      return true;
    }
    std::error_code candidate_ec;
    const auto candidate_canonical =
      std::filesystem::weakly_canonical(candidate.path, candidate_ec);
    if (!ec && !candidate_ec && candidate_canonical == loaded_canonical) {
      return true;
    }
  }
  return false;
}

std::string SearchHint(const DriverSpec& spec) {
  std::string hint{spec.install_hint};
  if (!spec.env_var.empty()) {
    absl::StrAppend(&hint, hint.empty() ? "" : " ", "Set ", spec.env_var,
                    " to the library file or its directory.");
  }
  return hint;
}

}  // namespace

void* DriverLibrary::RawSymbol(std::string_view name) const {
  return ::dlsym(_handle, std::string{name}.c_str());
}

const DriverLibrary& LoadDriver(const DriverSpec& spec,
                                std::string_view configured_path) {
  SDB_ASSERT(!spec.name.empty());
  SDB_ASSERT(spec.verify);
  auto request = ResolveRequest(spec, configured_path);
  auto& registry = GetRegistry();
  absl::MutexLock lock{&registry.mutex};
  if (const auto it = registry.libraries.find(spec.name);
      it != registry.libraries.end()) {
    const auto& loaded = *it->second.library;
    if (request.pinned && !SamePath(loaded.Path(), request.candidates)) {
      THROW_SQL_ERROR(
        ERR_CODE(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
        ERR_MSG("the ", spec.name, " driver is already loaded from ",
                loaded.Path(), "; it cannot be replaced with ",
                request.candidates.front().path),
        ERR_HINT("Restart the server to load a different ", spec.name,
                 " driver."));
    }
    return loaded;
  }
  void* handle = nullptr;
  std::string loaded_path;
  for (auto& candidate : request.candidates) {
    handle = ::dlopen(candidate.path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (handle) {
      loaded_path = ResolvedPath(handle, candidate.path);
      break;
    }
    const char* reason = ::dlerror();
    candidate.error = reason ? reason : "unknown dlopen failure";
  }
  if (!handle) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_UNDEFINED_FILE),
      ERR_MSG("the ", spec.name, " driver library was not found"),
      ERR_DETAIL("tried: ", absl::StrJoin(
                              request.candidates, "; ",
                              [](std::string* out, const Candidate& candidate) {
                                absl::StrAppend(out, candidate.path, " (via ",
                                                candidate.source, ": ",
                                                candidate.error, ")");
                              })),
      ERR_HINT(SearchHint(spec)));
  }
  auto library =
    std::make_unique<const DriverLibrary>(handle, std::move(loaded_path));
  if (const auto error = spec.verify(*library, spec.argument); !error.empty()) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYSTEM_ERROR),
                    ERR_MSG("the ", spec.name, " driver at ", library->Path(),
                            " is not usable: ", error),
                    ERR_HINT(SearchHint(spec)));
  }
  std::string version;
  if (spec.version) {
    version = spec.version(*library, spec.argument);
  }
  if (spec.initialize) {
    if (const auto error = spec.initialize(*library, spec.argument);
        !error.empty()) {
      THROW_SQL_ERROR(ERR_CODE(ERRCODE_SYSTEM_ERROR),
                      ERR_MSG("the ", spec.name, " driver at ", library->Path(),
                              " failed to initialize: ", error));
    }
  }
  const auto [it, inserted] = registry.libraries.try_emplace(
    spec.name, std::move(library), std::move(version),
    static_cast<bool>(spec.initialize));
  SDB_ASSERT(inserted);
  return *it->second.library;
}

std::vector<DriverStatus> LoadedDrivers() {
  auto& registry = GetRegistry();
  absl::MutexLock lock{&registry.mutex};
  std::vector<DriverStatus> drivers;
  drivers.reserve(registry.libraries.size());
  for (const auto& [name, loaded] : registry.libraries) {
    drivers.push_back(
      {name, loaded.library->Path(), loaded.version, loaded.initialized});
  }
  absl::c_sort(drivers, [](const DriverStatus& lhs, const DriverStatus& rhs) {
    return lhs.name < rhs.name;
  });
  return drivers;
}

}  // namespace irs
