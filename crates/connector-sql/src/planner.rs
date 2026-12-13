//! Planning offered reads for a SQL-speaking Connector.
//!
//! The SDK's initial decomposition reads the whole base table remotely and
//! keeps the offered filter, fetch, and projection local. Three rules then
//! move work remotely, bottom up: the whole filter, when the Connector accepts
//! its condition; the fetch, once no local filter remains below it and the
//! dialect has a clause for it; and a projection of plain columns once no
//! other local work remains below it. A filter moves whole or not at all;
//! splitting conjuncts is left to a later rule.

use std::marker::PhantomData;

use connector_sdk::{
    ExecutableQueryResult, LogicalExpression, LogicalExpressionKind, LogicalPlan, LogicalRelation,
    Planner, PlanningError, QueryPlan, RewriteContext, RewriteRule, RewriteRuleSet, Session,
    TableReference,
};

use crate::{SqlConnector, SqlRead, translate};

/// What one planning call knows about the read table.
pub struct PlanningMetadata<C: SqlConnector> {
    table: TableReference,
    facts: C::PlanningFacts,
}

/// The planner of a SQL-speaking Connector: the shared filter, fetch, and
/// projection rules over the Connector's semantic decision, and SQL
/// generation through its dialect.
pub struct SqlPlanner<C>(PhantomData<fn() -> C>);

impl<C: SqlConnector> Planner<C> for SqlPlanner<C> {
    type Facts = PlanningMetadata<C>;

    fn planning_facts(
        session: &Session<C>,
        offered_plan: &LogicalPlan,
    ) -> Result<(TableReference, PlanningMetadata<C>), PlanningError> {
        let (table, facts) = C::planning_facts(session, offered_plan)?;
        Ok((table.clone(), PlanningMetadata { table, facts }))
    }

    fn rewrite_rules() -> RewriteRuleSet<PlanningMetadata<C>> {
        let mut rules = RewriteRuleSet::new();
        rules.push(FilterPushdown::<C>(PhantomData));
        rules.push(FetchPushdown::<C>(PhantomData));
        rules.push(ProjectionPushdown);
        rules
    }

    /// Renders the final remote plan as one statement over the table's
    /// physical relation, whose names are the table reference's names and
    /// whose columns are the base schema's field names.
    ///
    /// A plan the dialect cannot render is `Unsupported`.
    fn generate_query(
        remote_plan: &LogicalPlan,
        metadata: &PlanningMetadata<C>,
    ) -> Result<ExecutableQueryResult<SqlRead>, PlanningError> {
        let Some((_, base_schema)) = remote_plan.table_read() else {
            return Ok(ExecutableQueryResult::Unsupported {
                reason: "the remote plan reads no table".to_owned(),
            });
        };
        let columns: Vec<String> = base_schema
            .fields()
            .iter()
            .map(|field| field.name().to_owned())
            .collect();
        Ok(
            match translate::<C>(remote_plan, metadata.table.names(), &columns) {
                Ok(rendered) => ExecutableQueryResult::Executable(SqlRead { sql: rendered.sql }),
                Err(error) => ExecutableQueryResult::Unsupported {
                    reason: error.to_string(),
                },
            },
        )
    }
}

/// The local plan's operators above its `RemoteResult`, in the order the
/// offered plan allows: `Project? -> Fetch? -> Filter?`.
///
/// Rules take the local plan apart into these layers, move one of them to
/// the remote plan, and rebuild the rest.
struct LocalLayers<'a> {
    project: Option<(&'a [LogicalExpression], &'a [i32])>,
    fetch: Option<(u64, Option<u64>)>,
    filter: Option<&'a LogicalExpression>,
    /// The relation below the layers: `RemoteResult` for every local plan
    /// these rules produce.
    input: &'a LogicalRelation,
}

impl<'a> LocalLayers<'a> {
    /// Takes the layers off a local relation.
    fn of(relation: &'a LogicalRelation) -> Self {
        let (project, relation) = match relation {
            LogicalRelation::Project {
                input,
                expressions,
                output_mapping,
            } => (
                Some((expressions.as_slice(), output_mapping.as_slice())),
                input.as_ref(),
            ),
            relation => (None, relation),
        };
        let (fetch, relation) = match relation {
            LogicalRelation::Fetch {
                input,
                offset,
                count,
            } => (Some((*offset, *count)), input.as_ref()),
            relation => (None, relation),
        };
        let (filter, input) = match relation {
            LogicalRelation::Filter { input, condition } => (Some(condition), input.as_ref()),
            relation => (None, relation),
        };
        Self {
            project,
            fetch,
            filter,
            input,
        }
    }

    /// Rebuilds the local relation from the remaining layers, or `None` when
    /// none remains and the local plan would only return the remote result.
    fn into_relation(self) -> Option<LogicalRelation> {
        if self.project.is_none() && self.fetch.is_none() && self.filter.is_none() {
            return None;
        }
        let mut relation = self.input.clone();
        if let Some(condition) = self.filter {
            relation = LogicalRelation::Filter {
                input: Box::new(relation),
                condition: condition.clone(),
            };
        }
        if let Some((offset, count)) = self.fetch {
            relation = LogicalRelation::Fetch {
                input: Box::new(relation),
                offset,
                count,
            };
        }
        if let Some((expressions, output_mapping)) = self.project {
            relation = LogicalRelation::Project {
                input: Box::new(relation),
                expressions: expressions.to_vec(),
                output_mapping: output_mapping.to_vec(),
            };
        }
        Some(relation)
    }
}

/// Moves one layer of the local plan onto the remote plan's root.
///
/// `remote_relation` is the remote plan's new relation and `remaining` the
/// local layers left. While local work remains, the remote output keeps the
/// names its `RemoteResult` carries; without it, the local plan's root
/// names, which may rename the output, move to the remote plan.
fn move_layer(
    plan: &QueryPlan,
    local: &LogicalPlan,
    remote_relation: LogicalRelation,
    remaining: LocalLayers<'_>,
) -> QueryPlan {
    let remote = plan.remote_plan();
    let local_relation = remaining.into_relation();
    let output_names = match local_relation {
        Some(_) => remote.output_names(),
        None => local.output_names(),
    };
    let remote_plan = remote
        .clone()
        .with_root(remote_relation, output_names.to_vec());
    let local_plan = local_relation.map(|relation| {
        local
            .clone()
            .with_root(relation, local.output_names().to_vec())
    });
    QueryPlan::new(remote_plan, local_plan)
}

/// Moves the whole offered filter into the remote plan when Connector `C`
/// accepts its condition; otherwise leaves it local.
struct FilterPushdown<C>(PhantomData<fn() -> C>);

impl<C: SqlConnector> RewriteRule<PlanningMetadata<C>> for FilterPushdown<C> {
    fn id(&self) -> &'static str {
        "sql.filter-pushdown"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        context: RewriteContext<'_, PlanningMetadata<C>>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan() else {
            return Ok(plan);
        };
        let mut layers = LocalLayers::of(local.relation());
        let Some(condition) = layers.filter.take() else {
            return Ok(plan);
        };
        if !matches!(layers.input, LogicalRelation::RemoteResult { .. })
            || !C::runs_remotely(condition, &context.metadata.facts)
        {
            return Ok(plan);
        }
        let remote_relation = LogicalRelation::Filter {
            input: Box::new(plan.remote_plan().relation().clone()),
            condition: condition.clone(),
        };
        Ok(move_layer(&plan, local, remote_relation, layers))
    }
}

/// Moves the offered fetch into the remote plan when no filter remains
/// below it and Connector `C`'s dialect has a clause for it; otherwise
/// leaves it local.
///
/// A fetch above a local filter would count rows the filter later removes,
/// so it moves only after the filter has.
struct FetchPushdown<C>(PhantomData<fn() -> C>);

impl<C: SqlConnector> RewriteRule<PlanningMetadata<C>> for FetchPushdown<C> {
    fn id(&self) -> &'static str {
        "sql.fetch-pushdown"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        _context: RewriteContext<'_, PlanningMetadata<C>>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan() else {
            return Ok(plan);
        };
        let mut layers = LocalLayers::of(local.relation());
        let Some((offset, count)) = layers.fetch.take() else {
            return Ok(plan);
        };
        if layers.filter.is_some()
            || !matches!(layers.input, LogicalRelation::RemoteResult { .. })
            || C::fetch_clause(offset, count).is_none()
        {
            return Ok(plan);
        }
        let remote_relation = LogicalRelation::Fetch {
            input: Box::new(plan.remote_plan().relation().clone()),
            offset,
            count,
        };
        Ok(move_layer(&plan, local, remote_relation, layers))
    }
}

/// Moves a projection of plain columns into the remote plan when it is the
/// only local work left.
struct ProjectionPushdown;

impl<M> RewriteRule<M> for ProjectionPushdown {
    fn id(&self) -> &'static str {
        "sql.projection-pushdown"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        _context: RewriteContext<'_, M>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan() else {
            return Ok(plan);
        };
        let (input, expressions, output_mapping) = match local.relation() {
            LogicalRelation::Project {
                input,
                expressions,
                output_mapping,
            } => (input, expressions, output_mapping),
            _ => return Ok(plan),
        };
        let plain = expressions
            .iter()
            .all(|expression| matches!(expression.kind, LogicalExpressionKind::Field { .. }));
        if !plain || !matches!(input.as_ref(), LogicalRelation::RemoteResult { .. }) {
            return Ok(plan);
        }
        let remote = plan.remote_plan();
        let remote_plan = remote.clone().with_root(
            LogicalRelation::Project {
                input: Box::new(remote.relation().clone()),
                expressions: expressions.clone(),
                output_mapping: output_mapping.clone(),
            },
            local.output_names().to_vec(),
        );
        Ok(QueryPlan::new(remote_plan, None))
    }
}
