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

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "iresearch/analysis/dict/stopword_set.hpp"
#include "iresearch/analysis/tokenizer.hpp"
#include "iresearch/analysis/tokenizers/pipeline.hpp"
#include "iresearch/io/buffer/pool.hpp"
#include "iresearch/io/cache/external_file_cache.hpp"
#include "iresearch/io/cache/object_cache.hpp"
#include "iresearch/io/cache/shared_object_cache.hpp"
#include "iresearch/runtime/client_context.hpp"
#include "iresearch/runtime/config.hpp"
#include "iresearch/runtime/runtime.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/types/value.hpp"

namespace tests {

inline void DropCachedBlocks(duckdb::ExternalFileCache& cache) {
  cache.SetEnabled(false);
  cache.SetEnabled(true);
}

inline duckdb::SharedObjectCache& Cache() {
  return irs::Runtime::Get().SharedObjects();
}

inline irs::analysis::MakeContext MakeCtx(
  duckdb::LogicalTypeId input = duckdb::LogicalTypeId::VARCHAR) {
  return {.input = input, .cache = Cache()};
}

inline std::shared_ptr<const irs::analysis::StopwordSet> Stopwords(
  const std::vector<std::string>& words,
  duckdb::SharedObjectCache& cache = Cache()) {
  auto set = std::make_unique<irs::analysis::StopwordSet>();
  for (const auto& word : words) {
    set->Insert(word);
  }
  return irs::analysis::StopwordSet::GetOrBuild(cache, std::move(set));
}

template<typename Options>
irs::analysis::Tokenizer::ptr Make(const Options& options) {
  return Options::Owner::Make(options, MakeCtx());
}

inline irs::analysis::Tokenizer::ptr MakeChain(
  std::vector<irs::analysis::Tokenizer::ptr> stages) {
  if (stages.size() == 1) {
    return std::move(stages.front());
  }
  return std::make_unique<irs::analysis::PipelineTokenizer>(std::move(stages));
}

void EvictFor(uint64_t bytes,
              const duckdb::GlobalObjectCache::Handle& requester = {});

void EvictEverything();

class [[nodiscard]] MemoryLimit {
 public:
  explicit MemoryLimit(uint64_t spare) {
    EvictEverything();
    _pool.SetLimit(_pool.GetUsedMemory() + spare, "");
  }
  ~MemoryLimit() { _pool.SetLimit(_before, ""); }

  MemoryLimit(const MemoryLimit&) = delete;
  MemoryLimit& operator=(const MemoryLimit&) = delete;

 private:
  duckdb::BufferPool& _pool = duckdb::BufferPool::Get();
  const uint64_t _before = _pool.GetMaxMemory();
};

class [[nodiscard]] ScopedSetting {
 public:
  explicit ScopedSetting(std::string_view name)
    : _option{*duckdb::RuntimeConfig::GetOptionByName(name)} {}
  ScopedSetting(std::string_view name, const duckdb::Value& value)
    : ScopedSetting{name} {
    irs::Runtime::Get().Config().SetOption(_option, value);
  }
  ~ScopedSetting() { irs::Runtime::Get().Config().ResetOption(_option); }

  ScopedSetting(const ScopedSetting&) = delete;
  ScopedSetting& operator=(const ScopedSetting&) = delete;

 private:
  const duckdb::ConfigurationOption& _option;
};

class [[nodiscard]] DisabledCodecs {
 public:
  explicit DisabledCodecs(std::vector<duckdb::CompressionType> codecs) {
    irs::Runtime::Get().Config().SetDisabledCompressionMethods(
      std::move(codecs));
  }
  ~DisabledCodecs() {
    irs::Runtime::Get().Config().SetDisabledCompressionMethods({});
  }

  DisabledCodecs(const DisabledCodecs&) = delete;
  DisabledCodecs& operator=(const DisabledCodecs&) = delete;
};

class [[nodiscard]] WorkerThreads {
 public:
  explicit WorkerThreads(duckdb::idx_t total) { Set(total); }
  ~WorkerThreads() { Set(_before); }

  WorkerThreads(const WorkerThreads&) = delete;
  WorkerThreads& operator=(const WorkerThreads&) = delete;

 private:
  static void Set(duckdb::idx_t total) {
    auto& config = irs::Runtime::Get().Config();
    irs::Runtime::SetThreads(
      total, duckdb::Settings::Get<duckdb::ExternalThreadsSetting>(config));
    config.options.maximum_threads = total;
  }

  const duckdb::idx_t _before =
    irs::Runtime::Get().Config().options.maximum_threads;
};

}  // namespace tests
