// Offered plans: one native scan region as a complete Substrait request.
//
// The region is the scan's base read, the filters DuckDB pushed into it that
// Substrait can express, a LIMIT directly above the scan, and the columns the
// query references, in the contract's
// `RelRoot -> ProjectRel -> FetchRel? -> FilterRel? -> ReadRel` shape.
#pragma once

#include <optional>
#include <string>
#include <vector>

#include "catalog.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "substrait/plan.pb.h"

namespace scalardb_analytics_duckdb {

// The URIs of the profile's function extensions.
extern const char *const COMPARISON_FUNCTIONS_URI;
extern const char *const BOOLEAN_FUNCTIONS_URI;

// Translates one filter DuckDB pushed into the scan to a Substrait condition
// over the base schema. Returns false when Substrait cannot express its
// meaning, in which case the filter stays in DuckDB.
bool TranslateFilter(const duckdb::Expression &filter, const duckdb::LogicalGet &get, const TableShape &shape,
                     substrait::Expression &condition);

// The rows a fetch keeps of its input: it skips `offset` rows and returns at
// most `count` of the rest, or all of them without a count.
struct Fetch {
	duckdb::idx_t offset;
	std::optional<duckdb::idx_t> count;
};

// Builds the offered plan that reads `columns`, positions in the base schema,
// of the rows satisfying every condition, and of those the rows `fetch`
// keeps.
substrait::Plan OfferedPlan(const TableShape &shape, const std::vector<duckdb::idx_t> &columns,
                            const std::vector<substrait::Expression> &conditions, const std::optional<Fetch> &fetch);

} // namespace scalardb_analytics_duckdb
