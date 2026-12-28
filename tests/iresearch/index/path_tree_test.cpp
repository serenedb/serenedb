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

#include <iresearch/analysis/token_attributes.hpp>
#include <iresearch/index/path_fields.hpp>
#include <iresearch/index/path_tree.hpp>
#include <iresearch/utils/pg/errcodes.hpp>
#include <iresearch/utils/pg/sql_exception.hpp>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "tests_shared.hpp"

namespace {

using Bytes = std::vector<irs::bstring>;

irs::PathTree MakeTree() {
  return irs::PathTree{duckdb::Allocator::DefaultAllocator()};
}

irs::bstring KeyOf(const irs::PathTree& tree, uint32_t node) {
  irs::bstring key;
  tree.ReadKey(node, key);
  return key;
}

Bytes Listed(const irs::PathKeys& keys) {
  Bytes listed;
  irs::bstring key;
  for (size_t i = 0; i != keys.Size(); ++i) {
    keys.ReadKey(i, key);
    EXPECT_EQ(key.size(), keys.KeySizeAt(i));
    listed.push_back(key);
  }
  return listed;
}

}  // namespace

TEST(PathTreeTest, AKeyIsItsRootAndSteps) {
  auto tree = MakeTree();
  const auto root = tree.Root(42);
  const auto items = tree.Elements(tree.Member(root, "items"));
  irs::bstring path;
  irs::AppendKeyStep(path, "items");
  irs::AppendArrayStep(path);
  irs::AppendKeyStep(path, std::string_view{"a\0b", 3});
  const auto key = KeyOf(tree, tree.Member(items, std::string_view{"a\0b", 3}));
  EXPECT_EQ(42, irs::PathKeyRoot(key));
  EXPECT_EQ(path, irs::PathKeyPath(key));
  EXPECT_EQ((std::string_view{"$.items[*].\"a\0b\"", 16}),
            irs::PathText(irs::PathKeyPath(key)));
}

TEST(PathTreeTest, EveryPathBelowAKeyIsAStepOfItsOwn) {
  irs::bstring path;
  irs::AppendDescendantStep(path);
  EXPECT_TRUE(irs::HasDescendantStep(path));
  EXPECT_FALSE(irs::HasArrayStep(path));
  EXPECT_EQ("$.**", irs::PathText(path));
  EXPECT_TRUE(irs::WithoutDescendantStep(path).empty());

  irs::bstring items;
  irs::AppendKeyStep(items, "items");
  irs::AppendArrayStep(items);
  EXPECT_FALSE(irs::HasDescendantStep(items));
  auto below = items;
  irs::AppendDescendantStep(below);
  EXPECT_TRUE(irs::HasDescendantStep(below));
  EXPECT_TRUE(irs::HasArrayStep(below));
  EXPECT_EQ("$.items[*].**", irs::PathText(below));
  EXPECT_EQ(items, irs::WithoutDescendantStep(below));

  for (const auto* key : {"\x01\x03", "**", "\x03", "a\x01\x03"}) {
    irs::bstring named;
    irs::AppendKeyStep(named, key);
    EXPECT_FALSE(irs::HasDescendantStep(named)) << key;
  }
}

TEST(PathTreeTest, FindsANodeAgain) {
  auto tree = MakeTree();
  const auto root = tree.Root(1);
  const auto a = tree.Member(root, "a");
  const auto elements = tree.Elements(a);
  const auto size = tree.Size();
  EXPECT_EQ(root, tree.Root(1));
  EXPECT_EQ(a, tree.Member(root, "a"));
  EXPECT_EQ(elements, tree.Elements(a));
  EXPECT_EQ(size, tree.Size());
  EXPECT_NE(a, tree.Member(a, "a"));
  EXPECT_NE(a, tree.Member(tree.Root(2), "a"));
  EXPECT_FALSE(tree.ThroughArray(a));
  EXPECT_TRUE(tree.ThroughArray(elements));
  EXPECT_TRUE(tree.ThroughArray(tree.Member(elements, "b")));
}

TEST(PathTreeTest, NumbersNodesAnewOnceCleared) {
  auto tree = MakeTree();
  for (const irs::field_id id : {1, 2}) {
    const auto root = tree.Root(id);
    auto previous = irs::PathTree::kNoNode;
    for (const auto* key : {"name", "size", "sku"}) {
      previous = tree.MemberAfter(root, previous, key);
      tree.Elements(previous);
    }
  }
  EXPECT_EQ(14, tree.Size());
  EXPECT_LT(0, tree.Memory());

  tree.Clear();
  EXPECT_EQ(0, tree.Size());
  EXPECT_EQ(0, tree.Memory());

  const auto root = tree.Root(2);
  EXPECT_EQ(0, root);
  const auto sku = tree.MemberAfter(root, irs::PathTree::kNoNode, "sku");
  EXPECT_EQ(1, sku);
  EXPECT_EQ(sku, tree.Member(root, "sku"));
  EXPECT_TRUE(tree.FirstIn(tree.NextObject(), sku));
  const auto key = KeyOf(tree, tree.Elements(sku));
  EXPECT_EQ(3, tree.Size());
  EXPECT_EQ(2, irs::PathKeyRoot(key));
  EXPECT_EQ("$.sku[*]", irs::PathText(irs::PathKeyPath(key)));
}

TEST(PathTreeTest, FindsAMemberAfterAnyOther) {
  std::mt19937 rng{11};
  auto tree = MakeTree();
  const auto root = tree.Root(1);
  const uint32_t objects[] = {root, tree.Root(2), tree.Elements(root),
                              tree.Member(root, "a")};
  const std::string_view names[] = {"", "a", "b", "ab", "abc", "c"};
  for (int i = 0; i != 5000; ++i) {
    const auto object = objects[rng() % std::size(objects)];
    auto previous = irs::PathTree::kNoNode;
    for (auto keys = rng() % 6; keys != 0; --keys) {
      const auto key = names[rng() % std::size(names)];
      previous = tree.MemberAfter(object, previous, key);
      ASSERT_EQ(tree.Member(object, key), previous);
    }
  }
  EXPECT_EQ(3 + std::size(objects) * std::size(names), tree.Size());
}

TEST(PathTreeTest, TellsTheFirstOfEqualKeysOfAnObject) {
  auto tree = MakeTree();
  const auto member = tree.Member(tree.Root(1), "a");
  const auto first = tree.NextObject();
  EXPECT_TRUE(tree.FirstIn(first, member));
  EXPECT_FALSE(tree.FirstIn(first, member));
  EXPECT_TRUE(tree.FirstIn(tree.NextObject(), member));
}

TEST(PathTreeTest, ListsKeysInTheOrderOfTheirBytes) {
  std::mt19937 rng{7};
  const std::vector<std::string> names{"",
                                       "a",
                                       "ab",
                                       "abc",
                                       "b",
                                       "A",
                                       "user",
                                       "username",
                                       "z",
                                       std::string(1, '\0'),
                                       std::string("\0a", 2),
                                       std::string("a\0", 2),
                                       std::string("a\0b", 3),
                                       "\x01",
                                       "\x01\x01",
                                       "a\x01",
                                       "a\x02",
                                       "\xC3\xA9",
                                       "\xFF",
                                       std::string(300, 'k'),
                                       std::string(300, 'k') + "l"};
  for (int round = 0; round != 50; ++round) {
    auto tree = MakeTree();
    std::vector<uint32_t> nodes;
    for (const irs::field_id root :
         {uint64_t{300}, uint64_t{2}, uint64_t{255}}) {
      nodes.push_back(tree.Root(root));
    }
    for (int i = 0; i != 200; ++i) {
      const auto parent = nodes[rng() % nodes.size()];
      nodes.push_back(rng() % 4 == 0
                        ? tree.Elements(parent)
                        : tree.Member(parent, names[rng() % names.size()]));
    }
    absl::c_sort(nodes);
    nodes.erase(std::unique(nodes.begin(), nodes.end()), nodes.end());
    std::erase_if(nodes, [&](uint32_t) { return rng() % 3 == 0; });
    Bytes sorted;
    for (const auto node : nodes) {
      sorted.push_back(KeyOf(tree, node));
    }
    absl::c_sort(sorted);
    absl::c_shuffle(nodes, rng);
    const auto keys = tree.KeysOf(nodes);
    ASSERT_EQ(sorted, Listed(keys));
    for (size_t i = 0; i != keys.Size(); ++i) {
      ASSERT_EQ(sorted[i], KeyOf(tree, keys.NumberAt(i)));
    }
  }
}

TEST(PathTreeTest, HoldsDeepPathsInLinearMemory) {
  auto tree = MakeTree();
  constexpr uint32_t kDepth = irs::kMaxPathBytes / 2;
  std::vector<uint32_t> nodes;
  auto node = tree.Root(1);
  for (uint32_t i = 0; i != kDepth; ++i) {
    nodes.push_back(node = tree.Member(node, "a"));
  }
  EXPECT_LT(tree.Memory(), size_t{kDepth} * 512);
  EXPECT_EQ(sizeof(irs::field_id) + irs::kMaxPathBytes,
            KeyOf(tree, node).size());
  const auto keys = tree.KeysOf(nodes);
  ASSERT_EQ(kDepth, keys.Size());
  EXPECT_EQ(KeyOf(tree, node), Listed(keys).back());
  ASSERT_SQL_ERROR(tree.Member(node, ""), ERRCODE_PROGRAM_LIMIT_EXCEEDED);
  ASSERT_SQL_ERROR(tree.Elements(node), ERRCODE_PROGRAM_LIMIT_EXCEEDED);
  EXPECT_EQ(kDepth + 1, tree.Size());
}

TEST(PathKeysTest, KeepsWhatWasWrittenOfAMerge) {
  auto tree = MakeTree();
  const auto root = tree.Root(1);
  std::vector<uint32_t> nodes;
  for (const auto* name : {"alpha", "alphabet", "beta", "gamma", "gammas"}) {
    nodes.push_back(tree.Member(root, name));
  }
  irs::PathKeys merged;
  irs::bstring key;
  irs::bstring added;
  const auto sorted = tree.KeysOf(nodes);
  for (size_t i = 0; i != sorted.Size(); ++i) {
    sorted.ReadKey(i, key);
    merged.Add(key, static_cast<uint32_t>(i));
    merged.ReadKey(i, added);
    EXPECT_EQ(key, added);
  }
  irs::WrittenPaths written{merged};
  for (const irs::field_id id :
       {irs::field_id{5}, irs::PathFieldOf(1), irs::PathFieldOf(1),
        irs::PathFieldOf(3), irs::PathFieldOf(4)}) {
    written.Add(id);
  }
  const auto all = Listed(merged);
  EXPECT_EQ((Bytes{all[1], all[3], all[4]}), Listed(written.Keys()));
  EXPECT_EQ(3, written.Keys().NumberAt(1));
}

TEST(PathKeysTest, AReaderGivesOneKeyOrManyAtATime) {
  auto tree = MakeTree();
  const auto root = tree.Root(9);
  std::vector<uint32_t> nodes;
  for (int i = 0; i != 1000; ++i) {
    nodes.push_back(tree.Member(tree.Member(root, "group"), std::to_string(i)));
  }
  const auto keys = tree.KeysOf(nodes);
  const auto all = Listed(keys);
  const irs::PathsReader reader{keys};

  Bytes single;
  auto& terms = reader.iterator();
  EXPECT_EQ(nullptr, irs::get<irs::PayAttr>(terms));
  while (terms.next()) {
    single.emplace_back(terms.value());
  }
  EXPECT_EQ(all, single);

  Bytes batched;
  auto& again = reader.iterator();
  irs::bytes_view views[100];
  irs::PostingRows postings[100];
  while (const auto n = again.NextTermsWithPostings(views, postings,
                                                    irs::IndexFeatures::None)) {
    for (size_t i = 0; i != n; ++i) {
      ASSERT_EQ(1, postings[i].span.count);
      EXPECT_EQ(keys.NumberAt(batched.size()), postings[i].span.docs[0]);
      batched.emplace_back(views[i]);
    }
    if (again.next()) {
      batched.emplace_back(again.value());
    }
  }
  EXPECT_EQ(all, batched);
}
