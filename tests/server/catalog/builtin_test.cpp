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

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <iresearch/parser/expression/function_expression.hpp>
#include <iresearch/parser/expression/window_expression.hpp>
#include <iresearch/pg/catalog/oids.hpp>
#include <iresearch/planner/routine_body.hpp>
#include <iresearch/utils/dispatch.hpp>
#include <iresearch/utils/down_cast.hpp>
#include <span>
#include <string_view>
#include <thread>
#include <vector>

#include "catalog/builtin.hpp"
#include "catalog/builtin_text.hpp"
#include "catalog/definition.hpp"
#include "catalog/kind.hpp"
#include "catalog/object.hpp"
#include "catalog/tree.hpp"

namespace sdb::catalog {
namespace {

void ExpectBuiltinCall(const auto& call, std::span<const Oid> path) {
  const std::string_view name = call.FunctionName();
  bool found = call.IsBuiltin() || name == "unnest";
  for (const auto schema : path) {
    Builtins::Get().Version().ForEachFunction(
      schema, name, [&](const ObjectPtr&) { found = true; });
  }
  EXPECT_TRUE(found) << name;
}

void ExpectBuiltinTree(const auto& tree, std::span<const Oid> path) {
  VisitTree(tree, TreeReader{
                    .expression =
                      [&](const duckdb::ParsedExpression& node) {
                        EXPECT_FALSE(node.HasQueryLocation());
                        switch (node.GetExpressionClass()) {
                          case duckdb::ExpressionClass::FUNCTION:
                            ExpectBuiltinCall(
                              irs::utils::downCast<duckdb::FunctionExpression>(node), path);
                            break;
                          case duckdb::ExpressionClass::WINDOW:
                            ExpectBuiltinCall(
                              irs::utils::downCast<duckdb::WindowExpression>(node), path);
                            break;
                          default:
                            break;
                        }
                      },
                    .relation =
                      [](const duckdb::TableRef& node) {
                        EXPECT_FALSE(node.query_location.IsValid());
                      },
                    .query = [](const duckdb::QueryNode&) {},
                  });
}

TEST(BuiltinTest, EveryTextIsATreeThatCallsBuiltins) {
  uint32_t views = 0;
  uint32_t macros = 0;
  Builtins::Get().Version().ForEach([&](const ObjectPtr& object) {
    SCOPED_TRACE(object->header.name);
    if (const auto* view = object->If<ViewDefinition>()) {
      ++views;
      const Oid path[] = {object->header.parent,
                          static_cast<Oid>(irs::pg::kPgCatalogSchema)};
      EXPECT_NO_THROW(ExpectBuiltinTree(*view->query, path));
    } else if (object->If<FunctionDefinition>()) {
      ++macros;
      EXPECT_NO_THROW({
        const auto& body = duckdb::RoutineBody::Of(*object);
        if (body.query) {
          ExpectBuiltinTree(*body.query, {});
        } else {
          ExpectBuiltinTree(*body.expression, {});
        }
      });
    }
  });
  EXPECT_GT(views, 0u);
  EXPECT_GT(macros, 0u);
}

TEST(BuiltinTest, SignaturesAreValid) {
  Builtins::Get().Version().ForEach([](const ObjectPtr& object) {
    if (!IsBuiltinFunction(object->header.kind)) {
      return;
    }
    SCOPED_TRACE(object->header.name);
    irs::Resolve<BuiltinFunctionAxis>(object->header.kind, [&]<typename D> {
      for (const auto& function : object->As<D>().functions.functions) {
        EXPECT_NO_THROW(function->GetSignature().Verify());
      }
    });
  });
}

TEST(BuiltinTest, ThreadsShareTheTreeOfAView) {
  constexpr size_t kThreads = 8;
  const ViewQuery query{"SELECT oid, relname FROM pg_class"};
  std::vector<const duckdb::QueryNode*> trees(kThreads);
  std::atomic_uint32_t waiting = kThreads;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (auto& tree : trees) {
    threads.emplace_back([&] {
      --waiting;
      while (waiting != 0) {
      }
      tree = query.Get().get();
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (const auto* tree : trees) {
    EXPECT_TRUE(tree->Equals(&*query));
  }
  EXPECT_EQ(&query.Get(), &query.Get());

  const auto copy = query;
  EXPECT_NE(&*copy, &*query);
  EXPECT_TRUE(copy->Equals(&*query));
}

}  // namespace
}  // namespace sdb::catalog
