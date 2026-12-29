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

#include <absl/base/optimization.h>

#include <array>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "iresearch/formats/ivf/centroids.hpp"
#include "iresearch/formats/ivf/quantizer.hpp"
#include "iresearch/formats/posting_meta.hpp"
#include "iresearch/index/segment/view.hpp"
#include "iresearch/search/ann/batch.hpp"
#include "iresearch/search/ann/collector.hpp"
#include "iresearch/search/match/vector_slots.hpp"
#include "iresearch/search/plan/table_filter.hpp"
#include "iresearch/search/scorers/column_collector.hpp"
#include "iresearch/search/scorers/score_args.hpp"
#include "iresearch/search/scorers/score_function.hpp"
#include "iresearch/search/scorers/score_provider.hpp"

namespace irs::ann {

struct IvfProbe {
  uint32_t query;
  const float* centroid;
};

struct IvfCluster {
  PostingRecord record;
  uint32_t first;
  uint32_t count;
};

class IvfQueryScan {
 public:
  IvfQueryScan(std::unique_ptr<QuantizerReader> reader, score_t boost,
               float width);

  void Score(const irs::detail::ScoreArgs& args, const SegmentView& segment,
             const FieldProperties& field, irs::detail::TableFilter* table);

  QuantizerReader& Reader() noexcept { return *_reader; }

  bool TracksErrors() const noexcept { return _width > 0.f; }

  void StartCluster(const float* centroid);

  // The next rows may lie before the ones collected so far.
  void Rewind();

  void Collect(Collector& collector, std::span<const doc_id_t> docs,
               const uint64_t* admitted, const score_t* scores,
               const score_t* errors, score_t floor);

 private:
  static constexpr uint32_t kRun = irs::detail::ClusterScorer::kRun;

  uint32_t Narrow(uint32_t n);

  std::unique_ptr<QuantizerReader> _reader;
  irs::detail::ScaleProvider _provider;
  ScoreFunction _score;
  ColumnArgsFetcher* _fetcher = nullptr;
  irs::detail::TableFilter* _table = nullptr;
  score_t _boost;
  float _width;
  bool _started = false;
  ABSL_CACHELINE_ALIGNED std::array<doc_id_t, kRun> _docs;
  ABSL_CACHELINE_ALIGNED std::array<score_t, kRun> _kept;
  ABSL_CACHELINE_ALIGNED std::array<score_t, kRun> _spreads;
  ABSL_CACHELINE_ALIGNED std::array<score_t, kRun> _scores;
  ABSL_CACHELINE_ALIGNED std::array<doc_id_t, kRun> _all;
};

// Scores the rows of a cluster that lie in a range, for every query that probes
// the cluster.
class IvfClusterScan {
 public:
  IvfClusterScan(const duckdb::InputFile* doc_in,
                 const duckdb::InputFile& payload,
                 const PayloadBlockSetting& setting, size_t queries);

  // `scorer` is started on `cluster` with the readers of `probes`.
  void Run(const PostingRecord& cluster, std::span<const IvfProbe> probes,
           irs::detail::ClusterScorer& scorer, std::span<IvfQueryScan> scans,
           std::span<Collector> collectors, const uint64_t* admitted,
           doc_id_t min = doc_limits::kMin, doc_id_t max = doc_limits::kEOF);

 private:
  const duckdb::InputFile* _doc_in;
  irs::detail::VectorBlockReader _pay;
  std::vector<score_t> _floors;
  std::unique_ptr<score_t[]> _scores;
  std::unique_ptr<score_t[]> _errors;
};

void ScanIvfClusters(const duckdb::InputFile* doc_in,
                     const duckdb::InputFile& payload,
                     std::span<const IvfCluster> clusters,
                     std::span<const IvfProbe> probes,
                     std::span<IvfQueryScan> scans,
                     std::span<Collector> collectors, const uint64_t* admitted);

void IvfSearchBatch(const CentroidsTree& tree, const SegmentView& segment,
                    const PrepareContext& ctx, const VectorFilterOptions& opts,
                    const QueryBatch& batch, uint32_t effort,
                    std::span<Collector> collectors, const uint64_t* admitted);

}  // namespace irs::ann
