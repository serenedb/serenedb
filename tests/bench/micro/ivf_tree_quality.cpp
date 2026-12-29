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

#include <absl/algorithm/container.h>
#include <absl/container/flat_hash_set.h>
#include <absl/strings/numbers.h>
#include <absl/strings/str_format.h>
#include <absl/random/internal/pcg_engine.h>
#include <absl/strings/str_split.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iresearch/formats/ivf/centroids.hpp>
#include <iresearch/formats/ivf/clustering.hpp>
#include <iresearch/formats/ivf/ivf_reader.hpp>
#include <iresearch/formats/ivf/knn.hpp>
#include <iresearch/index/vector_kernels.hpp>
#include <iresearch/utils/shuffle.hpp>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "formats/ivf/memory_centroids_source.hpp"
#include "memory_output.hpp"

namespace {

class MappedFile {
 public:
  explicit MappedFile(const std::string& path) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) {
      absl::FPrintF(stderr, "cannot open %s\n", path);
      std::exit(1);
    }
    struct stat st{};
    ::fstat(fd, &st);
    _bytes = static_cast<size_t>(st.st_size);
    _data = ::mmap(nullptr, _bytes, PROT_READ, MAP_SHARED, fd, 0);
    ::close(fd);
    if (_data == MAP_FAILED) {
      absl::FPrintF(stderr, "cannot map %s\n", path);
      std::exit(1);
    }
  }
  MappedFile(const MappedFile&) = delete;
  MappedFile& operator=(const MappedFile&) = delete;
  ~MappedFile() { ::munmap(_data, _bytes); }

  const uint8_t* Data() const noexcept {
    return static_cast<const uint8_t*>(_data);
  }

 private:
  void* _data = nullptr;
  size_t _bytes = 0;
};

struct Matrix {
  const float* data;
  size_t n;
  uint32_t d;

  const float* Row(size_t i) const noexcept { return data + i * d; }
};

Matrix ReadFbin(const MappedFile& file) {
  int32_t header[2];
  std::memcpy(header, file.Data(), sizeof(header));
  return {.data = reinterpret_cast<const float*>(file.Data() + sizeof(header)),
          .n = static_cast<size_t>(header[0]),
          .d = static_cast<uint32_t>(header[1])};
}

struct GroundTruth {
  size_t nq;
  size_t k;
  const int32_t* ids;
};

GroundTruth ReadGroundTruth(const MappedFile& file) {
  int32_t header[2];
  std::memcpy(header, file.Data(), sizeof(header));
  return {
    .nq = static_cast<size_t>(header[0]),
    .k = static_cast<size_t>(header[1]),
    .ids = reinterpret_cast<const int32_t*>(file.Data() + sizeof(header))};
}

struct Options {
  std::string base;
  std::string queries;
  std::string gt;
  irs::VectorMetric metric = irs::VectorMetric::L2Sqr;
  irs::ClusteringAlgo algo = irs::ClusteringAlgo::Auto;
  std::string algo_name = "auto";
  irs::EMeansTraining training = irs::EMeansTraining::Fixed;
  std::string training_name = "fixed";
  bool node = false;
  size_t rows = 0;
  size_t k = 0;
  size_t rpc = 0;
  uint32_t dim = 0;
  size_t reps = 1;
  size_t niter = 0;
  double sample = 0;
  size_t cell_bytes = 0;
  size_t posting = 1024;
  size_t fanout = 0;
  size_t nq = 1000;
  size_t recall_at = 10;
  std::vector<uint32_t> nprobes = {1, 2, 4, 8, 16, 32, 64, 128};
  std::string label;
};

Options ParseOptions(int argc, char** argv) {
  Options o;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg{argv[i]};
    const auto eq = arg.find('=');
    if (eq == std::string_view::npos) {
      absl::FPrintF(stderr, "expected key=value, got %s\n", arg);
      std::exit(1);
    }
    const auto key = arg.substr(0, eq);
    const auto value = arg.substr(eq + 1);
    bool ok = true;
    if (key == "base") {
      o.base = value;
    } else if (key == "queries") {
      o.queries = value;
    } else if (key == "gt") {
      o.gt = value;
    } else if (key == "label") {
      o.label = value;
    } else if (key == "metric") {
      o.metric = value == "ip"       ? irs::VectorMetric::InnerProduct
                 : value == "cosine" ? irs::VectorMetric::Cosine
                                     : irs::VectorMetric::L2Sqr;
    } else if (key == "algo") {
      o.algo_name = value;
      o.algo = value == "lloyd"     ? irs::ClusteringAlgo::Lloyd
               : value == "skm"     ? irs::ClusteringAlgo::FlatSuperKMeans
               : value == "emeans"  ? irs::ClusteringAlgo::EMeans
               : value == "semeans" ? irs::ClusteringAlgo::SuperEMeans
                                    : irs::ClusteringAlgo::Auto;
      ok = value == "auto" || o.algo != irs::ClusteringAlgo::Auto;
    } else if (key == "training") {
      o.training_name = value;
      if (value == "fresh") {
        o.training = irs::EMeansTraining::Fresh;
      } else if (value == "full") {
        o.training = irs::EMeansTraining::Full;
      } else {
        o.training = irs::EMeansTraining::Fixed;
        ok = value == "fixed";
      }
    } else if (key == "mode") {
      o.node = value == "node";
    } else if (key == "rows") {
      ok = absl::SimpleAtoi(value, &o.rows);
    } else if (key == "k") {
      ok = absl::SimpleAtoi(value, &o.k);
    } else if (key == "rpc") {
      ok = absl::SimpleAtoi(value, &o.rpc);
    } else if (key == "dim") {
      ok = absl::SimpleAtoi(value, &o.dim);
    } else if (key == "reps") {
      ok = absl::SimpleAtoi(value, &o.reps);
    } else if (key == "niter") {
      ok = absl::SimpleAtoi(value, &o.niter);
    } else if (key == "sample") {
      ok = absl::SimpleAtod(value, &o.sample);
    } else if (key == "cell_bytes") {
      ok = absl::SimpleAtoi(value, &o.cell_bytes);
    } else if (key == "posting") {
      ok = absl::SimpleAtoi(value, &o.posting);
    } else if (key == "fanout") {
      ok = absl::SimpleAtoi(value, &o.fanout);
    } else if (key == "nq") {
      ok = absl::SimpleAtoi(value, &o.nq);
    } else if (key == "nprobes") {
      o.nprobes.clear();
      for (const auto part : absl::StrSplit(value, ',')) {
        uint32_t p = 0;
        ok = ok && absl::SimpleAtoi(part, &p);
        o.nprobes.push_back(p);
      }
    } else {
      ok = false;
    }
    if (!ok) {
      absl::FPrintF(stderr, "bad argument %s\n", arg);
      std::exit(1);
    }
  }
  if (o.training != irs::EMeansTraining::Fixed) {
    if (o.algo != irs::ClusteringAlgo::Auto &&
        o.algo != irs::ClusteringAlgo::EMeans) {
      absl::FPrintF(stderr,
                    "streaming training requires algo=emeans or auto\n");
      std::exit(1);
    }
    o.algo = irs::ClusteringAlgo::EMeans;
    o.algo_name = "emeans-" + o.training_name;
  }
  const bool node_ok = o.node && !o.base.empty() && o.k != 0 &&
                       (o.rpc != 0 || o.training == irs::EMeansTraining::Full);
  const bool tree_ok = !o.node && !o.base.empty() && !o.queries.empty() &&
                       (!o.gt.empty() || o.rows != 0);
  if (!node_ok && !tree_ok) {
    absl::FPrintF(
      stderr,
      "usage: ivf_tree_quality base=<fbin> queries=<fbin> gt=<bin> "
      "[rows=N] [metric=l2|ip|cosine] [algo=auto|lloyd|skm|emeans|semeans] "
      "[training=fixed|fresh|full] [niter=N] [sample=F] [cell_bytes=B] "
      "[posting=T] [nq=N] "
      "[nprobes=1,2,...] [label=S]\n"
      "       ivf_tree_quality mode=node base=<fbin> k=K rpc=R [dim=D] "
      "[training=fixed|fresh|full] [rows=N] [cell_bytes=B] "
      "[reps=N] [metric=...] [algo=...] [niter=N] [label=S]\n");
    std::exit(1);
  }
  return o;
}

double Seconds(std::chrono::steady_clock::time_point since) {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - since)
    .count();
}

double Objective(irs::VectorMetric metric, const float* x, const float* c,
                 uint32_t d) {
  double dot = 0;
  double xx = 0;
  double l2 = 0;
  for (uint32_t t = 0; t < d; ++t) {
    dot += double{x[t]} * c[t];
    xx += double{x[t]} * x[t];
    const double diff = double{x[t]} - c[t];
    l2 += diff * diff;
  }
  if (irs::VectorMetricIsAngular(metric)) {
    return xx > 0 ? 1.0 - dot / std::sqrt(xx) : 1.0;
  }
  return l2;
}

constexpr uint32_t kTrainSeed = 42;
constexpr uint64_t kSampleSeed = 7;

std::vector<float> SampleRows(const Matrix& base, size_t n, uint32_t d,
                              bool normalize) {
  std::vector<size_t> order(base.n);
  absl::c_iota(order, size_t{0});
  absl::random_internal::pcg32_oneseq_engine rng{kSampleSeed};
  irs::Shuffle<size_t>(order, rng);
  std::vector<float> rows(n * d);
  for (size_t i = 0; i < n; ++i) {
    std::memcpy(rows.data() + i * d, base.Row(order[i]),
                size_t{d} * sizeof(float));
  }
  if (normalize) {
    irs::NormalizeRows(rows.data(), n, d);
  }
  return rows;
}

double NodeObjective(irs::VectorMetric metric, std::span<const float> rows,
                     uint32_t d, std::span<const float> centroids) {
  const size_t n = rows.size() / d;
  const size_t k = centroids.size() / d;
  std::vector<float> score(n);
  std::vector<int64_t> label(n);
  double total = 0;
  if (irs::VectorMetricIsAngular(metric)) {
    irs::NearestIP(rows.data(), n, centroids.data(), k, d, score.data(),
                   label.data());
    for (size_t i = 0; i < n; ++i) {
      double xx = 0;
      for (const float x : rows.subspan(i * d, d)) {
        xx += double{x} * x;
      }
      total += xx > 0 ? 1.0 - score[i] / std::sqrt(xx) : 1.0;
    }
  } else {
    irs::NearestL2(rows.data(), n, centroids.data(), k, d, score.data(),
                   label.data());
    for (const float s : score) {
      total += s;
    }
  }
  return total / static_cast<double>(n);
}

int RunNode(const Options& opts, Matrix base) {
  if (opts.rows) {
    base.n = std::min(base.n, opts.rows);
  }
  const uint32_t d = opts.dim != 0 ? std::min(opts.dim, base.d) : base.d;
  const size_t n = opts.training == irs::EMeansTraining::Full
                     ? base.n
                     : std::min(base.n, opts.k * opts.rpc);
  const bool normalize = opts.metric == irs::VectorMetric::Cosine;
  const bool fixed = opts.training == irs::EMeansTraining::Fixed;
  const auto rows =
    fixed ? SampleRows(base, n, d, normalize) : std::vector<float>{};
  std::vector<float> window;
  if (!fixed) {
    const size_t limit =
      opts.cell_bytes ? opts.cell_bytes / (d * sizeof(float)) : 8192;
    window.resize(std::min(n, std::max(opts.k, limit)) * d);
  }
  std::vector<float> scratch;
  const auto read = [&](std::span<const irs::TrainingRange> ranges,
                        irs::EMeansSink sink) {
    for (const auto [first, count] : ranges) {
      for (size_t i = 0; i < count; i += STANDARD_VECTOR_SIZE) {
        const size_t take = std::min<size_t>(STANDARD_VECTOR_SIZE, count - i);
        if (d == base.d && !normalize) {
          sink({base.Row(first + i), take * d});
          continue;
        }
        scratch.resize(take * d);
        for (size_t j = 0; j < take; ++j) {
          std::copy_n(base.Row(first + i + j), d, scratch.data() + j * d);
        }
        if (normalize) {
          irs::NormalizeRows(scratch.data(), take, d);
        }
        sink(scratch);
      }
    }
  };
  std::vector<float> rotation;
  double rotate_s = 0;
  if (opts.algo == irs::ClusteringAlgo::FlatSuperKMeans) {
    rotation = irs::MakeRotation(d, kTrainSeed);
    std::vector<float> rotated(rows.size());
    const auto start = std::chrono::steady_clock::now();
    irs::ApplyRotation(rotation.data(), d, n, rows.data(), rotated.data());
    rotate_s = Seconds(start);
  }
  std::vector<double> times;
  std::vector<float> centroids;
  for (size_t r = 0; r < std::max<size_t>(opts.reps, 1); ++r) {
    const auto start = std::chrono::steady_clock::now();
    if (fixed) {
      centroids = irs::TrainCentroids(
        opts.metric, rows.data(), n, static_cast<uint32_t>(opts.k), d,
        kTrainSeed, static_cast<uint32_t>(opts.niter), 1, opts.algo,
        rotation.empty() ? nullptr : rotation.data());
    } else {
      centroids = irs::TrainStreamingEMeans(
        opts.metric, base.n, n, static_cast<uint32_t>(opts.k), d, kTrainSeed,
        static_cast<uint32_t>(opts.niter), window, read);
    }
    times.push_back(Seconds(start));
  }
  absl::c_sort(times);
  const double objective = [&] {
    if (fixed && !opts.rows) {
      return NodeObjective(opts.metric, rows, d, centroids);
    }
    double total = 0;
    read({{0, base.n}}, [&](std::span<const float> batch) {
      total +=
        NodeObjective(opts.metric, batch, d, centroids) * (batch.size() / d);
    });
    return total / base.n;
  }();
  absl::PrintF("node,%s,%s,%d,%d,%d,%d,%d,%d,%.4f,%.4f,%.6f,%.4f\n", opts.label,
               opts.algo_name, static_cast<int>(opts.metric), d, opts.k,
               opts.rpc, n, times.size(), times.front(),
               times[times.size() / 2], objective, rotate_s);
  return 0;
}

std::vector<int32_t> SubsetGroundTruth(irs::VectorMetric metric,
                                       const Matrix& base, size_t n,
                                       const Matrix& queries, size_t nq,
                                       size_t at) {
  const uint32_t d = base.d;
  std::vector<float> q(queries.data, queries.data + nq * d);
  std::vector<float> normalized;
  const float* x = base.data;
  if (metric == irs::VectorMetric::Cosine) {
    normalized.assign(base.data, base.data + n * d);
    irs::NormalizeRows(normalized.data(), n, d);
    irs::NormalizeRows(q.data(), nq, d);
    x = normalized.data();
  }
  std::vector<float> norms;
  if (metric == irs::VectorMetric::L2Sqr) {
    norms.resize(n);
    irs::NormsL2Sqr(x, n, d, norms.data());
  }
  std::vector<float> score(n);
  std::vector<int32_t> order(n);
  std::vector<int32_t> ids(nq * at);
  for (size_t i = 0; i < nq; ++i) {
    irs::InnerProducts(q.data() + i * d, x, d, n, score.data());
    if (!norms.empty()) {
      for (size_t j = 0; j < n; ++j) {
        score[j] = 2.f * score[j] - norms[j];
      }
    }
    absl::c_iota(order, int32_t{0});
    absl::c_partial_sort(order, order.begin() + static_cast<ptrdiff_t>(at),
                         [&](int32_t l, int32_t r) {
                           return score[l] > score[r];
                         });
    std::copy_n(order.begin(), at, ids.begin() + static_cast<ptrdiff_t>(i * at));
  }
  return ids;
}

int Main(int argc, char** argv) {
  const auto opts = ParseOptions(argc, argv);
  const MappedFile base_file{opts.base};
  const auto base = ReadFbin(base_file);
  if (opts.node) {
    return RunNode(opts, base);
  }
  const MappedFile query_file{opts.queries};
  const auto queries = ReadFbin(query_file);
  const uint32_t d = base.d;
  const size_t n = opts.rows != 0 ? std::min(opts.rows, base.n) : base.n;
  std::unique_ptr<MappedFile> gt_file;
  std::vector<int32_t> subset_ids;
  const auto gt = [&] -> GroundTruth {
    if (n < base.n) {
      const size_t subset_nq = std::min(opts.nq, queries.n);
      subset_ids = SubsetGroundTruth(opts.metric, base, n, queries, subset_nq,
                                     opts.recall_at);
      return {.nq = subset_nq, .k = opts.recall_at, .ids = subset_ids.data()};
    }
    gt_file = std::make_unique<MappedFile>(opts.gt);
    return ReadGroundTruth(*gt_file);
  }();
  const bool normalize = opts.metric == irs::VectorMetric::Cosine;
  const size_t nq = std::min({opts.nq, queries.n, gt.nq});
  const size_t at = std::min(opts.recall_at, gt.k);

  const auto start = std::chrono::steady_clock::now();
  const auto built = tests::BuildCentroids({base.data, n * d}, d, opts.metric,
                                           {.posting_size = opts.posting,
                                            .max_fanout = opts.fanout,
                                            .sample_factor = opts.sample,
                                            .cell_bytes = opts.cell_bytes,
                                            .algo = opts.algo,
                                            .training = opts.training,
                                            .niter = opts.niter});
  const double build_s = Seconds(start);
  const auto& builder = built.builder;

  const size_t slots = builder.NumClusters();
  std::vector<uint64_t> sizes(slots, 0);
  double objective = 0;
  std::vector<float> row(d);
  for (size_t i = 0; i < n; ++i) {
    const size_t c = built.cluster[i];
    ++sizes[c];
    std::memcpy(row.data(), base.Row(i), size_t{d} * sizeof(float));
    if (normalize) {
      irs::NormalizeRows(row.data(), 1, d);
    }
    objective +=
      Objective(opts.metric, row.data(), builder.ClusterCentroid(c).data(), d);
  }
  double square = 0;
  uint64_t max_posting = 0;
  size_t leaves = 0;
  for (const uint64_t s : sizes) {
    square += static_cast<double>(s) * static_cast<double>(s);
    max_posting = std::max(max_posting, s);
    leaves += s != 0;
  }
  const double imbalance = static_cast<double>(leaves) * square /
                           (static_cast<double>(n) * static_cast<double>(n));

  duckdb::MemoryStream file;
  const auto meta = builder.Serialize(file);
  const auto input = tests::OpenBytes({file.GetData(), file.GetPosition()});
  const irs::CentroidsTree tree{meta, 0, *input};
  duckdb::InputFileReader in{*input};

  absl::PrintF(
    "# label=%s n=%d d=%d metric=%d algo=%d training=%s niter=%d sample=%g "
    "posting=%d "
    "slots=%d leaves=%d levels=%d root=%d train_s=%.3f obj=%.6f "
    "imbalance=%.4f max_posting=%d\n",
    opts.label, n, d, static_cast<int>(opts.metric),
    static_cast<int>(opts.algo), opts.training_name, opts.niter, opts.sample,
    opts.posting, slots, leaves, tree.Levels(), tree.Root().size, build_s,
    objective / static_cast<double>(n), imbalance, max_posting);
  absl::PrintF("label,nprobe,recall,scanned\n");
  std::vector<float> query(d);
  std::vector<uint32_t> probed;
  for (const uint32_t nprobe : opts.nprobes) {
    double hits = 0;
    double scanned = 0;
    for (size_t q = 0; q < nq; ++q) {
      std::memcpy(query.data(), queries.Row(q), size_t{d} * sizeof(float));
      if (normalize) {
        irs::NormalizeRows(query.data(), 1, d);
      }
      probed.clear();
      tree.Search(query, in, nprobe, probed, nullptr);
      absl::flat_hash_set<uint32_t> set;
      for (const uint32_t c : probed) {
        if (set.insert(c).second) {
          scanned += static_cast<double>(sizes[c]);
        }
      }
      for (size_t r = 0; r < at; ++r) {
        const auto id = gt.ids[q * gt.k + r];
        hits += id >= 0 && static_cast<size_t>(id) < n &&
                set.contains(static_cast<uint32_t>(
                  built.cluster[static_cast<size_t>(id)]));
      }
    }
    absl::PrintF("%s,%d,%.4f,%.1f\n", opts.label, nprobe,
                 hits / static_cast<double>(nq * at),
                 scanned / static_cast<double>(nq));
  }
  return 0;
}

}  // namespace

[[maybe_unused]] static const bool kMain =
  sdb::bench::AddMain(SDB_BENCH_MODULE, &Main);
