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

#include <absl/strings/str_cat.h>

#include <array>
#include <fstream>
#include <iterator>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "iresearch/analysis/fast_text/model.hpp"
#include "iresearch/analysis/tokenizers/classification.hpp"
#include "iresearch/analysis/tokenizers/nearest_neighbors.hpp"
#include "iresearch/utils/error/sql_exception.hpp"
#include "tests/iresearch/analysis/fast_text/writer.hpp"
#include "tests/iresearch/test_resources.hpp"
#include "tests/iresearch/tests_shared.hpp"
#include "tests/iresearch/token_sink_utils.hpp"

namespace {

using irs::fast_text::Model;
using tests::fast_text::Config;

struct Scored {
  std::string_view name;
  float score;
};

using Top3 = std::array<Scored, 3>;
using Top4 = std::array<Scored, 4>;

constexpr std::string_view kTexts[] = {
  "salt pepper oil\n",
  "crème brûlée naïve\n",
  "соль перец 盐 糖\n",
  "unknown words only xyzzy\n",
  "salt __label__baking oil\n",
  "bake\nfry boil",
  "zest </s> dough",
  "  butter\t\thoney\v yeast\f flour\r sugar \n",
  "saltpepper oilyest crèmes\n",
};

constexpr std::string_view kUnknown[] = {"saltpepper", "crèmes", "xyzzy"};

constexpr std::string_view kQueries[] = {"salt", "crème", "соль",
                                         "盐",   "</s>",  "butter"};

class FastTextModelTest : public TestBase {
 protected:
  std::string Write(std::string_view name, const Config& config) {
    auto path = (test_dir() / name).string();
    tests::fast_text::WriteModel(path, config);
    return path;
  }

  void CheckPredictions(const Model& model,
                        std::span<const Top3, std::size(kTexts)> expected) {
    Model::Scratch scratch;
    std::vector<irs::fast_text::Prediction> predictions;
    for (size_t i = 0; i < std::size(kTexts); ++i) {
      model.Predict(kTexts[i], 3, 0.0f, scratch, predictions);
      ASSERT_EQ(3, predictions.size()) << i;
      for (size_t j = 0; j < 3; ++j) {
        EXPECT_EQ(absl::StrCat("__label__", expected[i][j].name),
                  model.Label(predictions[j].label))
          << i << ' ' << j;
        EXPECT_NEAR(expected[i][j].score, predictions[j].probability, 2e-5)
          << i << ' ' << j;
      }
    }
    model.Predict("", 3, 0.0f, scratch, predictions);
    EXPECT_TRUE(predictions.empty());
    model.Predict("\n salt", 3, 0.0f, scratch, predictions);
    EXPECT_EQ(3, predictions.size());
  }

  void CheckNearest(const Model& model,
                    std::span<const std::string_view> queries,
                    std::span<const Top4> expected) {
    ASSERT_EQ(queries.size(), expected.size());
    Model::Scratch scratch;
    std::vector<irs::fast_text::Neighbor> neighbors;
    for (size_t i = 0; i < queries.size(); ++i) {
      model.Nearest(queries[i], 4, scratch, neighbors);
      ASSERT_EQ(4, neighbors.size()) << i;
      for (size_t j = 0; j < 4; ++j) {
        EXPECT_EQ(expected[i][j].name, model.Entry(neighbors[j].word))
          << i << ' ' << j;
        EXPECT_NEAR(expected[i][j].score, neighbors[j].similarity, 2e-5)
          << i << ' ' << j;
      }
    }
  }
};

constexpr Top3 kSoftmax[] = {
  {{{"baking", 0.268575f}, {"sauces", 0.20246f}, {"frying", 0.189468f}}},
  {{{"frying", 0.27466f}, {"sauces", 0.207297f}, {"drinks", 0.20278f}}},
  {{{"salads", 0.206638f}, {"baking", 0.206329f}, {"drinks", 0.204328f}}},
  {{{"frying", 0.230514f}, {"drinks", 0.209473f}, {"salads", 0.206973f}}},
  {{{"sauces", 0.246686f}, {"baking", 0.230311f}, {"frying", 0.222996f}}},
  {{{"baking", 0.327824f}, {"sauces", 0.230121f}, {"frying", 0.212407f}}},
  {{{"sauces", 0.245951f}, {"drinks", 0.223925f}, {"frying", 0.199625f}}},
  {{{"baking", 0.265454f}, {"frying", 0.196649f}, {"drinks", 0.189733f}}},
  {{{"baking", 0.211061f}, {"frying", 0.209709f}, {"sauces", 0.209175f}}},
};

constexpr Top3 kHs[] = {
  {{{"baking", 0.536277f}, {"frying", 0.243289f}, {"salads", 0.089165f}}},
  {{{"baking", 0.49555f}, {"frying", 0.299418f}, {"salads", 0.0892001f}}},
  {{{"baking", 0.52662f}, {"frying", 0.236589f}, {"salads", 0.123548f}}},
  {{{"baking", 0.542731f}, {"frying", 0.23988f}, {"salads", 0.119231f}}},
  {{{"baking", 0.567087f}, {"frying", 0.250238f}, {"salads", 0.0751969f}}},
  {{{"baking", 0.569847f}, {"frying", 0.26178f}, {"salads", 0.0857413f}}},
  {{{"baking", 0.505125f}, {"frying", 0.29155f}, {"salads", 0.114549f}}},
  {{{"baking", 0.494886f}, {"frying", 0.270513f}, {"salads", 0.10857f}}},
  {{{"baking", 0.500623f}, {"frying", 0.274689f}, {"salads", 0.0989566f}}},
};

constexpr Top3 kNs[] = {
  {{{"frying", 0.538993f}, {"salads", 0.50001f}, {"drinks", 0.461027f}}},
  {{{"salads", 0.453272f}, {"baking", 0.422515f}, {"sauces", 0.414909f}}},
  {{{"salads", 0.562187f}, {"drinks", 0.492198f}, {"baking", 0.47659f}}},
  {{{"sauces", 0.492198f}, {"baking", 0.47659f}, {"frying", 0.453272f}}},
  {{{"salads", 0.55448f}, {"baking", 0.51563f}, {"frying", 0.48439f}}},
  {{{"frying", 0.743178f}, {"baking", 0.492198f}, {"drinks", 0.492198f}}},
  {{{"baking", 0.538993f}, {"salads", 0.51563f}, {"drinks", 0.492198f}}},
  {{{"frying", 0.50001f}, {"baking", 0.48439f}, {"salads", 0.430157f}}},
  {{{"salads", 0.51563f}, {"drinks", 0.461027f}, {"baking", 0.453272f}}},
};

constexpr Top3 kOva[] = {
  {{{"frying", 0.562187f}, {"baking", 0.538993f}, {"salads", 0.48439f}}},
  {{{"baking", 0.52343f}, {"frying", 0.51563f}, {"salads", 0.437833f}}},
  {{{"frying", 0.50001f}, {"baking", 0.47659f}, {"salads", 0.453272f}}},
  {{{"baking", 0.51563f}, {"frying", 0.47659f}, {"salads", 0.468801f}}},
  {{{"frying", 0.562187f}, {"baking", 0.50001f}, {"salads", 0.468801f}}},
  {{{"salads", 0.538993f}, {"frying", 0.468801f}, {"drinks", 0.392347f}}},
  {{{"salads", 0.51563f}, {"frying", 0.430157f}, {"drinks", 0.392347f}}},
  {{{"frying", 0.507822f}, {"baking", 0.48439f}, {"salads", 0.468801f}}},
  {{{"frying", 0.546748f}, {"baking", 0.52343f}, {"salads", 0.453272f}}},
};

constexpr Top3 kWide[] = {
  {{{"frying", 0.261764f}, {"sauces", 0.253986f}, {"drinks", 0.225924f}}},
  {{{"drinks", 0.2829f}, {"salads", 0.18828f}, {"frying", 0.179171f}}},
  {{{"sauces", 0.351135f}, {"drinks", 0.34545f}, {"salads", 0.115893f}}},
  {{{"drinks", 0.244221f}, {"sauces", 0.23485f}, {"salads", 0.21127f}}},
  {{{"sauces", 0.378203f}, {"drinks", 0.199177f}, {"frying", 0.145874f}}},
  {{{"sauces", 0.475094f}, {"baking", 0.208897f}, {"salads", 0.174332f}}},
  {{{"sauces", 0.261268f}, {"frying", 0.243997f}, {"baking", 0.206272f}}},
  {{{"drinks", 0.259313f}, {"frying", 0.238079f}, {"salads", 0.220489f}}},
  {{{"drinks", 0.284536f}, {"frying", 0.236613f}, {"salads", 0.176514f}}},
};

constexpr Top3 kQuant[] = {
  {{{"frying", 0.276273f}, {"sauces", 0.215547f}, {"drinks", 0.19791f}}},
  {{{"sauces", 0.240643f}, {"salads", 0.209112f}, {"baking", 0.194575f}}},
  {{{"frying", 0.233723f}, {"drinks", 0.224095f}, {"sauces", 0.223242f}}},
  {{{"frying", 0.254547f}, {"salads", 0.20992f}, {"drinks", 0.20496f}}},
  {{{"salads", 0.255104f}, {"frying", 0.249028f}, {"sauces", 0.176921f}}},
  {{{"frying", 0.319238f}, {"baking", 0.222303f}, {"salads", 0.221675f}}},
  {{{"frying", 0.309082f}, {"sauces", 0.239241f}, {"drinks", 0.186144f}}},
  {{{"baking", 0.230209f}, {"sauces", 0.211489f}, {"frying", 0.196576f}}},
  {{{"sauces", 0.293415f}, {"frying", 0.228879f}, {"drinks", 0.182063f}}},
};

constexpr Top3 kQuantHs[] = {
  {{{"baking", 0.47098f}, {"frying", 0.280698f}, {"salads", 0.112468f}}},
  {{{"baking", 0.494788f}, {"frying", 0.252031f}, {"salads", 0.161248f}}},
  {{{"baking", 0.4852f}, {"frying", 0.270031f}, {"salads", 0.159081f}}},
  {{{"baking", 0.513604f}, {"frying", 0.195976f}, {"salads", 0.179105f}}},
  {{{"baking", 0.423511f}, {"frying", 0.260419f}, {"salads", 0.136341f}}},
  {{{"baking", 0.40616f}, {"frying", 0.298413f}, {"salads", 0.140974f}}},
  {{{"baking", 0.517549f}, {"frying", 0.214861f}, {"drinks", 0.150718f}}},
  {{{"baking", 0.544375f}, {"frying", 0.188736f}, {"salads", 0.164287f}}},
  {{{"baking", 0.553753f}, {"frying", 0.178486f}, {"salads", 0.111932f}}},
};

constexpr Top4 kSoftmaxNearest[] = {
  {{{"fry", 0.761677f},
    {"перец", 0.568585f},
    {"糖", 0.449896f},
    {"bake", 0.434442f}}},
  {{{"oil", 0.820646f},
    {"brûlée", 0.652321f},
    {"naïve", 0.610273f},
    {"boil", 0.605611f}}},
  {{{"dough", 0.552624f},
    {"naïve", 0.358669f},
    {"</s>", 0.314377f},
    {"zest", 0.225052f}}},
  {{{"糖", 0.614926f},
    {"zest", 0.530776f},
    {"salt", 0.237013f},
    {"bake", 0.0585747f}}},
  {{{"соль", 0.314377f},
    {"zest", 0.0877455f},
    {"bake", 0.0440924f},
    {"brûlée", 0.0345675f}}},
  {{{"honey", 0.527005f},
    {"flour", 0.510331f},
    {"brûlée", 0.483204f},
    {"pepper", 0.399055f}}},
};

constexpr Top4 kWideNearest[] = {
  {{{"sugar", 0.396904f},
    {"fry", 0.32945f},
    {"bake", 0.19678f},
    {"honey", 0.136303f}}},
  {{{"butter", 0.401909f},
    {"dough", 0.40074f},
    {"honey", 0.298892f},
    {"sugar", 0.254785f}}},
  {{{"bake", 0.498693f},
    {"перец", 0.340362f},
    {"honey", 0.21181f},
    {"boil", 0.200419f}}},
  {{{"zest", 0.232789f},
    {"naïve", 0.176998f},
    {"flour", 0.167988f},
    {"crème", 0.151335f}}},
  {{{"naïve", 0.161671f},
    {"соль", 0.118139f},
    {"yeast", 0.0918193f},
    {"boil", 0.0445084f}}},
  {{{"crème", 0.401909f},
    {"糖", 0.394512f},
    {"brûlée", 0.389279f},
    {"sugar", 0.284754f}}},
};

constexpr Top4 kQuantNearest[] = {
  {{{"dough", 0.594659f},
    {"</s>", 0.585082f},
    {"oil", 0.431157f},
    {"pepper", 0.4168f}}},
  {{{"naïve", 0.557468f},
    {"brûlée", 0.515945f},
    {"butter", 0.421883f},
    {"salt", 0.35001f}}},
  {{{"honey", 0.486444f},
    {"</s>", 0.422394f},
    {"盐", 0.301798f},
    {"fry", 0.244019f}}},
  {{{"fry", 0.610437f},
    {"pepper", 0.458452f},
    {"соль", 0.301798f},
    {"sugar", 0.229801f}}},
  {{{"salt", 0.585082f},
    {"соль", 0.422395f},
    {"oil", 0.293308f},
    {"bake", 0.210387f}}},
  {{{"flour", 0.605209f},
    {"zest", 0.553847f},
    {"crème", 0.421883f},
    {"naïve", 0.329773f}}},
};

constexpr Top4 kSoftmaxUnknown[] = {
  {{{"honey", 0.775542f},
    {"pepper", 0.747154f},
    {"sugar", 0.570574f},
    {"fry", 0.501552f}}},
  {{{"crème", 0.792093f},
    {"flour", 0.5736f},
    {"oil", 0.437404f},
    {"naïve", 0.431755f}}},
  {{{"brûlée", 0.484654f},
    {"yeast", 0.445208f},
    {"перец", 0.376268f},
    {"crème", 0.37504f}}},
};

constexpr Top4 kQuantUnknown[] = {
  {{{"pepper", 0.908989f},
    {"dough", 0.712239f},
    {"zest", 0.68833f},
    {"salt", 0.517339f}}},
  {{{"butter", 0.744471f},
    {"naïve", 0.738404f},
    {"crème", 0.672712f},
    {"brûlée", 0.378904f}}},
  {{{"dough", 0.903341f},
    {"salt", 0.693466f},
    {"pepper", 0.690938f},
    {"糖", 0.567909f}}},
};

constexpr std::string_view kSkipgramQueries[] = {
  "saltpepper", "crèmes", "xyzzy", "salt", "соль", "</s>"};

constexpr Top4 kSkipgramNearest[] = {
  {{{"flour", 0.822214f},
    {"pepper", 0.770761f},
    {"salt", 0.623578f},
    {"honey", 0.515624f}}},
  {{{"naïve", 0.697732f},
    {"crème", 0.591352f},
    {"zest", 0.549632f},
    {"salt", 0.525084f}}},
  {{{"crème", 0.658823f},
    {"fry", 0.606887f},
    {"pepper", 0.48393f},
    {"糖", 0.39513f}}},
  {{{"honey", 0.588588f},
    {"flour", 0.551763f},
    {"naïve", 0.455295f},
    {"zest", 0.446259f}}},
  {{{"crème", 0.477792f},
    {"pepper", 0.400708f},
    {"fry", 0.322928f},
    {"yeast", 0.304936f}}},
  {{{"boil", 0.833153f},
    {"flour", 0.363882f},
    {"盐", 0.335058f},
    {"pepper", 0.319324f}}},
};

const Config kSkipgram{
  .word_ngrams = 1, .loss = 2, .minn = 3, .maxn = 6, .model = 2, .seed = 8};

TEST_F(FastTextModelTest, softmax_with_subwords_and_word_ngrams) {
  const Model model{Write("softmax.bin", Config{})};
  CheckPredictions(model, kSoftmax);
  CheckNearest(model, kQueries, kSoftmaxNearest);
  CheckNearest(model, kUnknown, kSoftmaxUnknown);
}

TEST_F(FastTextModelTest, skipgram_nearest_words) {
  CheckNearest(Model{Write("skipgram.bin", kSkipgram)}, kSkipgramQueries,
               kSkipgramNearest);
}

TEST_F(FastTextModelTest, labels_and_words_without_subwords_have_no_neighbors) {
  Model::Scratch scratch;
  std::vector<irs::fast_text::Neighbor> neighbors;
  const Model model{Write("softmax.bin", Config{})};
  for (const std::string_view label : {"__label__baking", "__label__xyzzy"}) {
    model.Nearest(label, 4, scratch, neighbors);
    EXPECT_TRUE(neighbors.empty()) << label;
  }
  const Model plain{Write(
    "plain.bin", Config{.word_ngrams = 1, .bucket = 0, .minn = 0, .maxn = 0})};
  plain.Nearest("xyzzy", 4, scratch, neighbors);
  EXPECT_TRUE(neighbors.empty());
  plain.Nearest("salt", 4, scratch, neighbors);
  EXPECT_EQ(4, neighbors.size());
}

TEST_F(FastTextModelTest, words_with_a_nan_in_their_vector_have_no_neighbors) {
  const Config config{.word_ngrams = 1, .bucket = 0, .minn = 0, .maxn = 0};
  const auto path = Write("nan.bin", config);
  constexpr size_t kWordCount = std::size(tests::fast_text::kWords);
  const size_t row = config.dim * sizeof(float);
  const size_t output = sizeof(uint8_t) + 2 * sizeof(int64_t) +
                        std::size(tests::fast_text::kLabels) * row;
  {
    std::fstream file{path, std::ios::in | std::ios::out | std::ios::binary};
    for (size_t word = 2; word < kWordCount; word += 2) {
      file.seekp(
        -static_cast<std::streamoff>(output + (kWordCount - word) * row),
        std::ios::end);
      constexpr float kNan = std::numeric_limits<float>::quiet_NaN();
      file.write(reinterpret_cast<const char*>(&kNan), sizeof(kNan));
    }
  }
  const Model model{path};
  Model::Scratch scratch;
  std::vector<irs::fast_text::Neighbor> neighbors;
  model.Nearest("salt", kWordCount, scratch, neighbors);
  ASSERT_EQ(kWordCount / 2, neighbors.size());
  for (size_t i = 0; i != neighbors.size(); ++i) {
    EXPECT_TRUE(neighbors[i].word == 0 || neighbors[i].word % 2 == 1) << i;
    EXPECT_TRUE(i == 0 ||
                neighbors[i - 1].similarity >= neighbors[i].similarity)
      << i;
  }
  model.Nearest("pepper", kWordCount, scratch, neighbors);
  EXPECT_TRUE(neighbors.empty());
}

TEST_F(FastTextModelTest, hierarchical_softmax) {
  CheckPredictions(Model{Write("hs.bin", Config{.loss = 1, .seed = 2})}, kHs);
}

TEST_F(FastTextModelTest, negative_sampling) {
  CheckPredictions(Model{Write("ns.bin", Config{.loss = 2, .seed = 3})}, kNs);
}

TEST_F(FastTextModelTest, one_versus_all) {
  CheckPredictions(Model{Write("ova.bin", Config{.loss = 4, .seed = 4})}, kOva);
}

TEST_F(FastTextModelTest, wide_vectors_and_trigrams) {
  const Model model{Write(
    "wide.bin",
    Config{.dim = 40, .word_ngrams = 3, .minn = 3, .maxn = 6, .seed = 5})};
  CheckPredictions(model, kWide);
  CheckNearest(model, kQueries, kWideNearest);
}

TEST_F(FastTextModelTest, quantized_and_pruned) {
  const Model model{Write("quant.ftz", Config{.pruned = 30,
                                              .quantized = true,
                                              .quantized_output = true,
                                              .qnorm = true,
                                              .seed = 6})};
  CheckPredictions(model, kQuant);
  CheckNearest(model, kQueries, kQuantNearest);
  CheckNearest(model, kUnknown, kQuantUnknown);
}

TEST_F(FastTextModelTest, quantized_hierarchical_softmax) {
  CheckPredictions(
    Model{Write("quant_hs.ftz",
                Config{.loss = 1, .pruned = 30, .quantized = true, .seed = 7})},
    kQuantHs);
}

TEST_F(FastTextModelTest, threshold_and_top_k) {
  const Model model{Write("softmax.bin", Config{})};
  Model::Scratch scratch;
  std::vector<irs::fast_text::Prediction> predictions;
  model.Predict(kTexts[0], 5, 0.2f, scratch, predictions);
  ASSERT_EQ(2, predictions.size());
  EXPECT_EQ("__label__baking", model.Label(predictions[0].label));
  EXPECT_EQ("__label__sauces", model.Label(predictions[1].label));
  model.Predict(kTexts[0], 1, 0.0f, scratch, predictions);
  ASSERT_EQ(1, predictions.size());
  EXPECT_EQ("__label__baking", model.Label(predictions[0].label));
}

TEST_F(FastTextModelTest, nearest_neighbors_tokenizer_with_subword_model) {
  auto stream = irs::analysis::NearestNeighborsTokenizer::Make(
    {.model_location = Write("softmax.bin", Config{}), .top_k = 2},
    tests::MakeCtx());
  ASSERT_NE(nullptr, stream);
  const auto tokens =
    tests::Analyze(*stream, "salt xyzzy __label__baking crème");
  ASSERT_TRUE(tokens.has_value());
  const std::vector<tests::AnalyzerToken> expected{
    {"fry", 1, 0, 33},   {"перец", 1, 0, 33}, {"brûlée", 2, 0, 33},
    {"yeast", 2, 0, 33}, {"oil", 3, 0, 33},   {"brûlée", 3, 0, 33},
  };
  EXPECT_EQ(expected, *tokens);
}

TEST_F(FastTextModelTest, classification_refuses_unsupervised_models) {
  EXPECT_ANY_THROW(irs::analysis::ClassificationTokenizer::Make(
    {.model_location = Write("skipgram.bin", kSkipgram)}, tests::MakeCtx()));
}

TEST_F(FastTextModelTest, classification_tokenizer) {
  auto stream = irs::analysis::ClassificationTokenizer::Make(
    {.model_location = Write("quant.ftz", Config{.pruned = 30,
                                                 .quantized = true,
                                                 .quantized_output = true,
                                                 .qnorm = true,
                                                 .seed = 6}),
     .top_k = 2},
    tests::MakeCtx());
  ASSERT_NE(nullptr, stream);
  const auto tokens = tests::Analyze(*stream, "salt pepper oil");
  ASSERT_TRUE(tokens.has_value());
  const std::vector<tests::AnalyzerToken> expected{
    {"__label__frying", 1, 0, 15},
    {"__label__sauces", 1, 0, 15},
  };
  EXPECT_EQ(expected, *tokens);
}

TEST_F(FastTextModelTest, rejects_damaged_files) {
  const auto path = Write("softmax.bin", Config{});
  std::string bytes;
  {
    std::ifstream in{path, std::ios::binary};
    bytes.assign(std::istreambuf_iterator<char>{in}, {});
  }
  for (const size_t size :
       {size_t{0}, size_t{6}, size_t{60}, bytes.size() / 2, bytes.size() - 1}) {
    const auto damaged = (test_dir() / "damaged.bin").string();
    std::ofstream{damaged, std::ios::binary}.write(
      bytes.data(), static_cast<std::streamsize>(size));
    EXPECT_THROW(Model{damaged}, irs::ConfigFileError) << size;
  }
  EXPECT_THROW(Model{(test_dir() / "missing.bin").string()},
               irs::ConfigFileError);
}

}  // namespace
