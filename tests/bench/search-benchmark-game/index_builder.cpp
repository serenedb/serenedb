////////////////////////////////////////////////////////////////////////////////
/// DISCLAIMER
///
/// Copyright 2025 SereneDB GmbH, Berlin, Germany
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

#include "index_builder.h"

#include <absl/algorithm/container.h>
#include <absl/strings/str_format.h>
#include <simdjson.h>

#include <atomic>
#include <cstdio>
#include <duckdb/common/serializer/write_stream.hpp>
#include <duckdb/main/database.hpp>
#include <iresearch/formats/format_utils.hpp>
#include <iresearch/index/file_names.hpp>
#include <iresearch/index/segment_list.hpp>
#include <iresearch/index/segment_view.hpp>
#include <iresearch/search/scorers/bm25.hpp>
#include <iresearch/store/storage.hpp>
#include <iresearch/utils/duckdb_engine.hpp>
#include <iresearch/utils/index_utils.hpp>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

namespace bench {

static std::string MakeDirectory(duckdb::FileSystem& fs,
                                 std::string_view path) {
  std::string root{path};
  if (!fs.DirectoryExists(root)) {
    fs.CreateDirectory(root);
  }
  return root;
}

IndexBuilder::IndexBuilder(std::string_view path,
                           const IndexBuilderOptions& opts,
                           const BenchConfig& config)
  : _opts{opts},
    _scorer{irs::BM25::Make(irs::BM25::Options{})},
    _dir{::irs::DuckDBEngine::Instance().instance(),
         MakeDirectory(duckdb::FileSystem::GetFileSystem(
                         ::irs::DuckDBEngine::Instance().instance()),
                       path)},
    _options{
      .scorer = _scorer.get(),
      .fields = tests::FieldOptions({}, opts.row_group_size),
      .limits = {.memory = config.segment_mem_max},
    } {
  if (opts.segment_docs_max != 0) {
    _options.limits.docs = opts.segment_docs_max;
  }
}

void IndexBuilder::Compact(const irs::CompactionPolicy& policy) {
  _dir.Merge(policy, _options);
  _dir.RemoveReleased();
}

void IndexBuilder::WriteSegmentList() {
  const auto reader = _dir.Read();
  std::vector<const irs::Segment*> segments;
  for (const auto& segment : reader) {
    SDB_ASSERT(!segment.HasDeletes());
    segments.push_back(&segment.Base());
  }
  irs::WriteWhole(_dir.Fs(), _dir.Fs().JoinPath(_dir.Root(), kSegmentListFile),
                  irs::format_utils::View(irs::WriteSegmentList(segments)),
                  true);
}

void Batch::Add(std::string_view id, std::string_view text) {
  _spans.push_back(
    {.offset = _arena.size(), .id = id.size(), .text = text.size()});
  _arena.append(id);
  _arena.append(text);
}

void Batch::Seal() {
  _docs.clear();
  _docs.reserve(_spans.size());
  const auto* base = _arena.data();
  for (const auto& span : _spans) {
    const auto* id = base + span.offset;
    _docs.push_back({.id = {id, span.id}, .text = {id + span.id, span.text}});
  }
}

void IndexBuilder::IndexFrom(LineSource& source, BatchHandlerFactory factory) {
  std::vector<std::jthread> threads;

  struct {
    absl::CondVar cond;
    std::atomic<bool> done{false};
    bool eof{false};
    absl::Mutex mutex;
    std::optional<Batch> ready;

    void Put(Batch&& batch) {
      absl::MutexLock lock{&mutex};
      while (ready) {
        cond.Wait(&mutex);
      }
      ready = std::move(batch);
      cond.notify_all();
    }

    void Close() {
      absl::MutexLock lock{&mutex};
      eof = true;
      cond.notify_all();
    }

    bool Take(Batch& batch) {
      {
        absl::MutexLock lock{&mutex};
        while (!ready && !eof) {
          cond.Wait(&mutex);
        }
        if (!ready) {
          done.store(true);
          return false;
        }
        batch = std::move(*ready);
        ready.reset();
        cond.notify_all();
      }
      batch.Seal();
      return true;
    }
  } batch_provider;

  threads.emplace_back([&batch_provider, &source,
                        batch_size = _opts.batch_size] {
    simdjson::ondemand::parser parser;
    std::string padded;
    Batch batch;
    std::string_view line;
    while (source.Next(line)) {
      if (line.empty()) {
        continue;
      }
      const auto* data = line.data();
      const auto capacity = line.size() + simdjson::SIMDJSON_PADDING;
      if (static_cast<size_t>(source.End() - data) < capacity) {
        padded.assign(line);
        padded.resize(capacity);
        data = padded.data();
      }
      simdjson::ondemand::document json;
      const auto error = parser.iterate(data, line.size(), capacity).get(json);
      SDB_ASSERT(error == simdjson::SUCCESS, "Failed to parse JSON document",
                 line);
      const std::string_view id = json["id"];
      const std::string_view text = json["text"];
      batch.Add(id, text);
      if (batch_size != 0 && batch.Size() >= batch_size) {
        batch_provider.Put(std::move(batch));
        batch = {};
      }
    }
    if (batch.Size() != 0) {
      batch_provider.Put(std::move(batch));
    }
    batch_provider.Close();
  });

  absl::Mutex compaction_mutex;
  absl::CondVar compaction_cv;

  // compaction threads
  const irs::index_utils::CompactionTier compaction_options;
  auto policy = irs::index_utils::MakePolicy(compaction_options);

  for (size_t i = _opts.compaction_threads; i; --i) {
    threads.emplace_back([&] {
      while (!batch_provider.done.load()) {
        {
          absl::MutexLock lock{&compaction_mutex};
          if (compaction_cv.WaitWithTimeout(
                &compaction_mutex,
                absl::Milliseconds(_opts.compaction_interval_ms))) {
            continue;
          }
        }

        absl::PrintF("[COMPACT]");
        std::fflush(stdout);
        Compact(policy);
      }
    });
  }

  // indexer threads
  for (size_t i = _opts.indexer_threads; i; --i) {
    threads.emplace_back([&, factory] {
      SDB_ASSERT(factory, "BatchHandlerFactory must not be null");
      auto handler = factory();
      Batch batch;

      while (batch_provider.Take(batch)) {
        auto ctx = _dir.Session(_options);
        (*handler)(batch, ctx);
        _dir.Commit(ctx);

        if (_opts.compaction_threads) {
          absl::MutexLock lock{&compaction_mutex};
          compaction_cv.notify_all();
        }
        absl::PrintF(".");
        std::fflush(stdout);
      }
    });
  }

  threads.clear();

  if (_opts.compact_all) {
    absl::PrintF("Compacting all segments:\n");
    std::fflush(stdout);
    Compact(irs::index_utils::MakePolicy(irs::index_utils::CompactionCount()));
  }
  WriteSegmentList();
}

bool TextField::Write(duckdb::WriteStream& out) const {
  out.WriteVarint<uint32_t>(static_cast<uint32_t>(text.size()));
  out.WriteData(reinterpret_cast<const irs::byte_type*>(text.data()),
                text.size());
  return true;
}

}  // namespace bench
