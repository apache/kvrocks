/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

#pragma once

#include <algorithm>
#include <cmath>
#include <variant>

#include "parse_util.h"
#include "search/plan_executor.h"

namespace kqir {

struct TopNExecutor : ExecutorNode {
  TopN *topn;

  struct ComparedRow {
    RowType row;
    double val;
  };

  std::vector<ComparedRow> rows;
  decltype(rows)::iterator rows_iter;
  bool initialized = false;

  TopNExecutor(ExecutorContext *ctx, TopN *topn) : ExecutorNode(ctx), topn(topn) {}

  StatusOr<Result> Next() override {
    if (!initialized) {
      const auto total = topn->limit->offset + topn->limit->count;
      if (total == 0) return end;
      const bool descending = topn->order->order == SortByClause::DESC;
      const auto before = [descending](const ComparedRow &lhs, const ComparedRow &rhs) {
        if (std::isnan(lhs.val)) return false;
        if (std::isnan(rhs.val)) return true;
        return descending ? lhs.val > rhs.val : lhs.val < rhs.val;
      };

      auto v = GET_OR_RET(ctx->Get(topn->op)->Next());

      while (!std::holds_alternative<End>(v)) {
        auto &row = std::get<RowType>(v);

        auto order_val = GET_OR_RET(ctx->Retrieve(ctx->db_ctx, row, topn->order->field->info));
        CHECK(order_val.IsNull() || order_val.Is<kqir::Numeric>());
        // TODO(twice): here we return NaN if this field is not found,
        // but we should consider to just skip this row instead.
        const auto order = order_val.IsNull() ? std::nan("") : order_val.Get<kqir::Numeric>();
        ComparedRow candidate{std::move(row), order};
        if (rows.size() < total) {
          rows.push_back(std::move(candidate));
          std::push_heap(rows.begin(), rows.end(), before);
        } else if (before(candidate, rows.front())) {
          std::pop_heap(rows.begin(), rows.end(), before);
          rows.back() = std::move(candidate);
          std::push_heap(rows.begin(), rows.end(), before);
        }

        v = GET_OR_RET(ctx->Get(topn->op)->Next());
      }

      if (rows.size() <= topn->limit->offset) {
        return end;
      }

      std::sort_heap(rows.begin(), rows.end(), before);
      rows_iter = rows.begin() + static_cast<std::ptrdiff_t>(topn->limit->offset);
      initialized = true;
    }

    if (rows_iter == rows.end()) {
      return end;
    }

    auto res = rows_iter->row;
    rows_iter++;
    return res;
  }
};

}  // namespace kqir
