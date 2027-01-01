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

#include "server/planner/index/options.hpp"

#include <absl/algorithm/container.h>
#include <absl/strings/ascii.h>
#include <absl/strings/match.h>
#include <absl/strings/str_cat.h>
#include <absl/strings/str_join.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <magic_enum/magic_enum.hpp>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "iresearch/formats/column/codecs/type.hpp"
#include "iresearch/formats/hnsw/graph.hpp"
#include "iresearch/runtime/settings.hpp"
#include "iresearch/utils/compression/type.hpp"
#include "iresearch/utils/error/errcodes.hpp"
#include "iresearch/utils/error/sql_exception_macro.hpp"
#include "server/catalog/statement/table.hpp"
#include "server/function/scalar/list/vector_function_names.hpp"
#include "server/session/connection_context.hpp"

namespace sdb::connector {
namespace {

using irs::VectorMetric;
using irs::VectorQuantization;

constexpr std::string_view kMetric = "metric";
constexpr std::string_view kQuant = "quant";
constexpr std::string_view kPqM = "pq_m";
constexpr std::string_view kRaBitQBits = "rabitq_bits";
constexpr std::string_view kNbBits = "nb_bits";
constexpr std::string_view kQueryBits = "query_bits";
constexpr std::string_view kM = "m";
constexpr std::string_view kEfConstruction = "ef_construction";
constexpr std::string_view kCompression = "compression";
constexpr std::string_view kCompressionLevel = "compression_level";
constexpr std::string_view kDistinct = "distinct";
constexpr std::string_view kMaxCells = "max_cells";

constexpr int kIvfPqDims = 2;
constexpr int kHnswPqDims = 4;

template<typename T>
struct Named {
  std::string_view name;
  T value;
};

constexpr auto kMetrics = std::to_array<Named<VectorMetric>>({
  {"l2", VectorMetric::L2Sqr},
  {"l1", VectorMetric::L1},
  {"cosine", VectorMetric::Cosine},
  {"ip", VectorMetric::InnerProduct},
});

constexpr auto kQuants = std::to_array<Named<VectorQuantization>>({
  {"sq8", VectorQuantization::SQ8},
  {"sq4", VectorQuantization::SQ4},
  {"usq8", VectorQuantization::USQ8},
  {"usq4", VectorQuantization::USQ4},
  {"fp16", VectorQuantization::FP16},
  {"bf16", VectorQuantization::BF16},
  {"pq", VectorQuantization::PQ},
  {"rabitq", VectorQuantization::RaBitQ},
  {"tq", VectorQuantization::TQ},
  {"bq", VectorQuantization::BQ},
  {"osq", VectorQuantization::OSQ},
  {"none", VectorQuantization::None},
});

template<typename T, size_t N>
std::string NamesOf(const std::array<Named<T>, N>& all,
                    std::string_view separator, std::span<const T> skip = {}) {
  std::vector<std::string_view> names;
  names.reserve(N);
  for (const auto& [name, value] : all) {
    if (!absl::c_linear_search(skip, value)) {
      names.push_back(name);
    }
  }
  return absl::StrJoin(names, separator);
}

std::string BitsHelp() {
  return absl::StrCat(
    "int ", irs::kRaBitQMinBits, "-", irs::kRaBitQMaxBits,
    " for quant='rabitq' with default ", irs::kRaBitQMinBits, "; int ",
    irs::kTQMinBits, "-", irs::kTQMaxBits,
    " or 1.5 for quant='tq' with default ", irs::kTQDefaultBits,
    "; 1, 1.5 or 2 for quant='bq' with default ", irs::kBQDefaultBits,
    "; 1, 2, 4, 7 or 8 for quant='osq' with default ", irs::kOSQDefaultBits,
    "), query_bits (int 1|4|8 for quant='bq' with default ",
    irs::kBQDefaultQueryBits,
    "; 4|8 for quant='osq' with nb_bits up to 4, default 4, otherwise equal "
    "to nb_bits), ");
}

std::string IvfHelp() {
  static constexpr std::array kNotCosine{VectorQuantization::RaBitQ,
                                         VectorQuantization::None};
  return absl::StrCat(
    "metric (string: ", NamesOf(kMetrics, "|"),
    ", REQUIRED), quant (string: ", NamesOf(kQuants, "|"),
    ", default sq8 for l2|ip|cosine and none for l1; ",
    NamesOf(kQuants, "|", std::span<const VectorQuantization>{kNotCosine}),
    " need l2|ip|cosine, rabitq needs l2|ip), pq_m (int >= 1, divides "
    "dimension, quant='pq' only, default auto ~d/",
    kIvfPqDims, "), nb_bits (alias ", kRaBitQBits, "; ", BitsHelp(),
    "compression (bool, default true; false stores the index vectors "
    "uncompressed (increases the search performance and the disk "
    "consumption))");
}

std::string HnswHelp() {
  return absl::StrCat(
    "metric (string: ", NamesOf(kMetrics, "|"),
    ", REQUIRED), quant (string: ", NamesOf(kQuants, "|"),
    ", default sq8, none for l1), pq_m (int >= 1, divides dimension, "
    "quant='pq' only, default auto ~d/",
    kHnswPqDims, "), nb_bits (", BitsHelp(), "m (int >= 2, default ",
    irs::kHnswDefaultM, "), ef_construction (int >= 1, default ",
    irs::kHnswDefaultEfConstruction,
    ", must be >= m), compression (bool, default true)");
}

struct Key {
  template<typename... Args>
  [[noreturn]] void Refuse(int code, const Args&... message) const {
    THROW_SQL_ERROR(ERR_CODE(code),
                    ERR_MSG("Column '", column, "': ", message...));
  }

  template<typename... Args>
  [[noreturn]] void RefuseValue(const Args&... message) const {
    Refuse(ERRCODE_INVALID_PARAMETER_VALUE, message...);
  }

  template<typename T>
  T Read(std::string_view option, const duckdb::Value& value,
         duckdb::LogicalTypeId type, std::string_view expected) const {
    if (const auto read = value.DefaultTryCastAs(type);
        read && !read->IsNull()) {
      return read->GetValue<T>();
    }
    Refuse(ERRCODE_DATATYPE_MISMATCH, method, " option '", option, "' must be ",
           expected, ", got '", value.ToString(), "'");
  }

  std::string ReadText(std::string_view option,
                       const duckdb::Value& value) const {
    return Read<std::string>(option, value, duckdb::LogicalTypeId::VARCHAR,
                             "a string");
  }

  uint32_t ReadPositive(std::string_view option,
                        const duckdb::Value& value) const {
    const auto number = Read<uint32_t>(
      option, value, duckdb::LogicalTypeId::UINTEGER, "an integer");
    if (number == 0) {
      RefuseValue(method, " option '", option, "' must be positive, got ",
                  number);
    }
    return number;
  }

  template<typename T, size_t N>
  T ReadNamed(std::string_view option, const duckdb::Value& value,
              const std::array<Named<T>, N>& all) const {
    const auto name = absl::AsciiStrToLower(ReadText(option, value));
    const auto it = absl::c_find_if(
      all, [&](const Named<T>& each) { return each.name == name; });
    if (it == all.end()) {
      RefuseValue("unknown ", method, " ", option, " '", name,
                  "'. Expected one of: ", NamesOf(all, " "));
    }
    return it->value;
  }

  std::string_view method;
  std::string_view column;
};

class VectorReader final {
 public:
  VectorReader(Key key, uint32_t dimension, bool multi_vector)
    : _key{key}, _multi_vector{multi_vector} {
    _info.d = static_cast<int>(dimension);
  }

  irs::ColumnOptions Ivf(duckdb::ClientContext& context,
                         const catalog::Options& options) && {
    for (const auto& [option, value] : options) {
      if (option == kRaBitQBits || option == kNbBits) {
        TakeBits(option, value);
      } else if (!Take(option, value)) {
        _key.RefuseValue("unknown ivf option '", option,
                         "'. Accepted options: ", IvfHelp());
      }
    }
    FinishMetric();
    if (_info.quant.kind != VectorQuantization::None &&
        _info.metric == VectorMetric::L1) {
      _key.RefuseValue(
        "ivf quantization supports only metric 'l2', 'ip', or 'cosine'");
    }
    if (_info.quant.kind == VectorQuantization::RaBitQ &&
        _info.metric == VectorMetric::Cosine) {
      _key.RefuseValue(
        "ivf rabitq quantization does not support metric 'cosine'");
    }
    _info.sample_factor = static_cast<float>(
      duckdb::Settings::Get<"sdb_ivf_sample_factor", double>(context));
    _info.posting_size = static_cast<uint32_t>(
      duckdb::Settings::Get<"sdb_ivf_posting_size", int32_t>(context));
    return Finish(kIvfPqDims);
  }

  irs::ColumnOptions Hnsw(const catalog::Options& options) && {
    _info.kind = irs::AnnKind::Hnsw;
    _info.m = irs::kHnswDefaultM;
    _info.ef_construction = irs::kHnswDefaultEfConstruction;
    for (const auto& [option, value] : options) {
      if (option == kNbBits) {
        TakeBits(option, value);
      } else if (option == kM) {
        _info.m = _key.ReadPositive(option, value);
      } else if (option == kEfConstruction) {
        _info.ef_construction = _key.ReadPositive(option, value);
      } else if (!Take(option, value)) {
        _key.RefuseValue("unknown hnsw option '", option,
                         "'. Accepted options: ", HnswHelp());
      }
    }
    FinishMetric();
    if (_info.m < 2) {
      _key.RefuseValue("hnsw option 'm' must be at least 2, got ", _info.m);
    }
    if (_info.ef_construction < _info.m) {
      _key.RefuseValue("hnsw option 'ef_construction' (", _info.ef_construction,
                       ") must be >= 'm' (", _info.m, ")");
    }
    _info.m = std::min(_info.m, irs::kHnswMaxM);
    _info.ef_construction =
      std::min(_info.ef_construction, irs::kHnswMaxEfConstruction);
    if (_info.quant.kind != VectorQuantization::None &&
        _info.metric == VectorMetric::L1) {
      _key.Refuse(ERRCODE_FEATURE_NOT_SUPPORTED,
                  "hnsw with metric = 'l1' supports only quant = none");
    }
    return Finish(kHnswPqDims);
  }

 private:
  bool Take(std::string_view option, const duckdb::Value& value) {
    if (option == kMetric) {
      _info.metric = _key.ReadNamed(option, value, kMetrics);
      _has_metric = true;
    } else if (option == kQuant) {
      _info.quant.kind = _key.ReadNamed(option, value, kQuants);
      _has_quant = true;
    } else if (option == kPqM) {
      _info.quant.pq_m = _key.ReadPositive(option, value);
    } else if (option == kQueryBits) {
      _info.quant.query_bits = _key.ReadPositive(option, value);
    } else if (option == kCompression) {
      _compressed = _key.Read<bool>(
        option, value, duckdb::LogicalTypeId::BOOLEAN, "a boolean");
    } else {
      return false;
    }
    return true;
  }

  void TakeBits(std::string_view option, const duckdb::Value& value) {
    if (_has_bits) {
      _key.RefuseValue(_key.method, " options '", kNbBits, "' and '",
                       kRaBitQBits, "' are aliases, specify only one");
    }
    _has_bits = true;
    _bits_option = option;
    const auto bits = _key.Read<double>(
      option, value, duckdb::LogicalTypeId::DOUBLE, "a number");
    const auto whole = std::floor(bits);
    const auto rest = bits - whole;
    if (!(whole >= 1) || whole > std::numeric_limits<uint32_t>::max()) {
      _key.RefuseValue(_key.method, " option '", option,
                       "' must be positive, got ", value.ToString());
    }
    if (rest != 0.0 && rest != 0.5) {
      _key.RefuseValue(_key.method, " option '", option,
                       "' must be a whole or half number of bits, got ",
                       value.ToString());
    }
    _info.quant.nb_bits = static_cast<uint32_t>(whole);
    _info.quant.half_bit = rest != 0.0;
  }

  void FinishMetric() {
    if (!_has_metric) {
      _key.RefuseValue(_key.method, " opclass requires the '", kMetric,
                       "' option (one of: ", NamesOf(kMetrics, ", "),
                       "). Example: ", _key.method, " (metric = 'l2')");
    }
    if (_multi_vector && _info.metric != VectorMetric::InnerProduct) {
      _key.RefuseValue(
        "an index over FLOAT[N][] needs metric = 'ip', which maxsim() scores "
        "with");
    }
    if (!_has_quant && _info.metric != VectorMetric::L1) {
      _info.quant.kind = VectorQuantization::SQ8;
    }
  }

  irs::ColumnOptions Finish(int pq_dims) {
    FinishPqM(pq_dims);
    FinishBits();
    FinishQueryBits();
    return {
      .compression = _compressed
                       ? duckdb::CompressionType::COMPRESSION_AUTO
                       : duckdb::CompressionType::COMPRESSION_UNCOMPRESSED,
      .ann_info = _info,
    };
  }

  void FinishPqM(int pq_dims) {
    auto& pq_m = _info.quant.pq_m;
    if (_info.quant.kind != VectorQuantization::PQ) {
      if (pq_m != 0) {
        _key.RefuseValue(_key.method, " option '", kPqM,
                         "' is only valid with quant 'pq'");
      }
      return;
    }
    if (pq_m == 0) {
      pq_m = 1;
      auto best = _info.d;
      for (int parts = 1; parts <= _info.d; ++parts) {
        const auto distance = std::abs(_info.d / parts - pq_dims);
        if (_info.d % parts == 0 && distance < best) {
          best = distance;
          pq_m = static_cast<uint32_t>(parts);
        }
      }
    }
    if (static_cast<uint32_t>(_info.d) % pq_m != 0) {
      _key.RefuseValue(_key.method, " option '", kPqM, "' (", pq_m,
                       ") must divide the vector dimension ", _info.d);
    }
  }

  void FinishBits() {
    auto& bits = _info.quant.nb_bits;
    const auto half = _info.quant.half_bit;
    const auto refuse = [&](const auto&... message) {
      _key.RefuseValue(_key.method, " option '", _bits_option, "' (", bits,
                       half ? ".5" : "", ") ", message...);
    };
    const auto set_default = [&](uint32_t value) {
      if (bits == 0) {
        bits = value;
      }
    };
    switch (_info.quant.kind) {
      case VectorQuantization::RaBitQ:
        set_default(irs::kRaBitQMinBits);
        if (bits > irs::kRaBitQMaxBits || half) {
          refuse("must be between ", irs::kRaBitQMinBits, " and ",
                 irs::kRaBitQMaxBits, " for quant 'rabitq'");
        }
        return;
      case VectorQuantization::TQ:
        set_default(irs::kTQDefaultBits);
        if (!irs::TQBitsValid(bits)) {
          refuse("must be between ", irs::kTQMinBits, " and ", irs::kTQMaxBits,
                 " for quant 'tq'");
        }
        if (half && !irs::TQHalfBitValid(bits)) {
          refuse(
            "is not a bit rate quant 'tq' has; the only fractional one is 1.5");
        }
        return;
      case VectorQuantization::BQ:
        set_default(irs::kBQDefaultBits);
        if (!irs::BQBitsValid(bits, half)) {
          refuse("must be 1, 1.5 or 2 for quant 'bq'");
        }
        return;
      case VectorQuantization::OSQ:
        set_default(irs::kOSQDefaultBits);
        if (half || !irs::OSQBitsValid(bits)) {
          refuse("must be 1, 2, 4, 7 or 8 for quant 'osq'");
        }
        return;
      default:
        if (bits != 0 || half) {
          _key.RefuseValue(
            _key.method, " option '", _bits_option,
            "' is only valid with quant 'rabitq', 'tq', 'bq' or 'osq'");
        }
    }
  }

  void FinishQueryBits() {
    const auto bits = _info.quant.nb_bits;
    auto& query_bits = _info.quant.query_bits;
    const auto refuse = [&](const auto&... message) {
      _key.RefuseValue(_key.method, " option '", kQueryBits, "' (", query_bits,
                       ") ", message...);
    };
    switch (_info.quant.kind) {
      case VectorQuantization::BQ:
        if (query_bits == 0) {
          query_bits = irs::kBQDefaultQueryBits;
        }
        if (!irs::BQQueryBitsValid(query_bits)) {
          refuse("must be 1, 4 or 8 for quant 'bq'");
        }
        return;
      case VectorQuantization::OSQ:
        if (query_bits == 0) {
          query_bits = irs::OSQDefaultQueryBits(bits);
        }
        if (!irs::OSQQueryBitsValid(bits, query_bits)) {
          refuse("must be ", bits <= 4 ? "4 or 8" : absl::StrCat(bits),
                 " for quant 'osq' with ", _bits_option, " ", bits);
        }
        return;
      default:
        if (query_bits != 0) {
          _key.RefuseValue(_key.method, " option '", kQueryBits,
                           "' is only valid with quant 'bq' or 'osq'");
        }
    }
  }

  Key _key;
  irs::AnnInfo _info;
  std::string_view _bits_option = kNbBits;
  bool _multi_vector;
  bool _has_metric = false;
  bool _has_quant = false;
  bool _has_bits = false;
  bool _compressed = true;
};

irs::DistinctStats ReadDistinct(duckdb::ClientContext& context, const Key& key,
                                const duckdb::Value& value,
                                const duckdb::LogicalType& type) {
  const auto name = key.ReadText(kDistinct, value);
  const auto mode = magic_enum::enum_cast<irs::DistinctStats>(
    name, magic_enum::case_insensitive);
  if (!mode) {
    key.RefuseValue(key.method, " option '", kDistinct,
                    "' must be 'none', 'sampled' or 'exact', got '", name, "'");
  }
  if (*mode != irs::DistinctStats::None &&
      (type.id() == duckdb::LogicalTypeId::BOOLEAN ||
       type.id() == duckdb::LogicalTypeId::BIT)) {
    ConnectionContext::Get(context).AddNotice(SQL_ERROR_DATA(
      ERR_CODE(ERRCODE_WARNING),
      ERR_MSG("Column '", key.column, "': distinct statistics of a ",
              type.ToString(), " column do not help query planning")));
  }
  return *mode;
}

}  // namespace

irs::ColumnOptions ReadVectorOptions(duckdb::ClientContext& context,
                                     std::string_view method,
                                     std::string_view column,
                                     const duckdb::LogicalType& type,
                                     const catalog::Options& options) {
  const auto dimension = VectorDimension(type);
  if (dimension == 0) {
    THROW_SQL_ERROR(ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
                    ERR_MSG("Column '", column,
                            "' must be FLOAT[N] or FLOAT[N][] to use the '",
                            method, "' opclass, not ", type.ToString()));
  }
  VectorReader reader{
    {.method = method, .column = column}, dimension, IsMultiVector(type)};
  return method == catalog::kIvfKeyMethod
           ? std::move(reader).Ivf(context, options)
           : std::move(reader).Hnsw(options);
}

void RequireShapes(std::string_view column, const duckdb::LogicalType& type) {
  if (!duckdb::GeoType::IsGeo(type)) {
    THROW_SQL_ERROR(
      ERR_CODE(ERRCODE_DATATYPE_MISMATCH),
      ERR_MSG("Column '", column,
              "' must be GEOMETRY or GEOGRAPHY to use the '",
              catalog::kGeoKeyMethod, "' opclass, not ", type.ToString()),
      ERR_HINT("Say which shapes the values hold with a cast, such as "
               "(TRY_CAST(",
               column, " AS geography)) ", catalog::kGeoKeyMethod, "."));
  }
}

irs::geo::GeoOptions ReadGeoOptions(std::string_view column,
                                    const duckdb::LogicalType& type,
                                    const catalog::Options& options) {
  RequireShapes(column, type);
  const Key key{.method = catalog::kGeoKeyMethod, .column = column};
  irs::geo::GeoOptions geo;
  for (const auto& [option, value] : options) {
    if (option != kMaxCells) {
      key.RefuseValue("unknown geo option '", option,
                      "'. Accepted options: max_cells (int 1-",
                      irs::geo::GeoOptions::kMostCells,
                      " or -1, default -1: the server chooses)");
    }
    geo.max_cells = key.Read<int32_t>(
      option, value, duckdb::LogicalTypeId::INTEGER, "an integer");
    if (geo.max_cells != irs::geo::GeoOptions::kAutomatic &&
        (geo.max_cells < 1 ||
         geo.max_cells > irs::geo::GeoOptions::kMostCells)) {
      key.RefuseValue("geo option 'max_cells' must be between 1 and ",
                      irs::geo::GeoOptions::kMostCells,
                      ", or -1 to let the server choose, got ", geo.max_cells);
    }
  }
  return geo;
}

void ReadIncludedOptions(duckdb::ClientContext& context, std::string_view name,
                         const duckdb::LogicalType& type,
                         const catalog::Options& options,
                         catalog::IncludedColumn& included) {
  const Key key{.method = catalog::kIncludedKeyMethod, .column = name};
  uint32_t level = 0;
  for (const auto& [option, value] : options) {
    if (option == kCompression) {
      const auto codec = key.ReadText(option, value);
      const auto* const known = absl::c_find_if(
        irs::codecs::kCodecTypes, [&](duckdb::CompressionType type) {
          return absl::EqualsIgnoreCase(duckdb::CompressionTypeToString(type),
                                        codec);
        });
      if (known == std::end(irs::codecs::kCodecTypes)) {
        THROW_SQL_ERROR(
          ERR_CODE(ERRCODE_INVALID_PARAMETER_VALUE),
          ERR_MSG("Column \"", name, "\": unknown compression '", codec, "'"));
      }
      included.compression = *known;
    } else if (option == kCompressionLevel) {
      level = key.ReadPositive(option, value);
    } else if (option == kDistinct) {
      included.distinct = ReadDistinct(context, key, value, type);
    } else {
      key.RefuseValue(
        "unknown included option '", option,
        "'. Accepted options: compression (string, default 'auto'), "
        "compression_level (integer, default the codec's), distinct (string: "
        "'none', 'sampled' or 'exact', default 'none')");
    }
  }
  catalog::CheckCodec(name, type, included.compression, level);
  included.compression_level = static_cast<uint8_t>(level);
}

}  // namespace sdb::connector
