//! An in-memory Connector that exercises the runtime and the C ABI in tests.
//!
//! It is registered only with the `test-connector` feature and never ships in
//! a product build. Its catalog is described on [`TestCatalog`]. A plan's
//! table binding selects what its read does: the binding `batches`, `<n>` or
//! `rows`, `<n>`, or a binding whose last name is one of the others, so that an
//! adapter can name them by a namespace and a table.
//!
//! | Binding | Read behavior |
//! | --- | --- |
//! | `batches`, `<n>` | Returns `n` batches of one row each |
//! | `rows`, `<n>` | Returns one batch of `n` rows |
//! | `values` | Returns a row of a fixed value of each column's type, then a row of nulls; it is checked against the unlisted table `test`, `values`, which has a column of every Analytics type |
//! | `decimals` | As `values`, in three rows: a decimal column holds 10.50 (unscaled 1050), its negation, then null, and any other column two fixed values, then null |
//! | `block` | Blocks the first pull until the read is cancelled |
//! | `fail` | Fails the first pull with a Data Source error carrying details |
//! | `fail-after`, `<n>` | Returns `n` batches of one row each, then fails the next pull as `fail` does |
//! | `break-connection` | Fails the first pull with a broken connection |
//! | `panic` | Panics in the first pull |
//! | `check-blocks` | The schema check's catalog read blocks until the read is cancelled |
//! | `break-connection-planning` | Planning fails with a broken connection |
//! | `panic-planning` | Planning panics |
//! | `unlowerable` | Returns 2 batches; a local filter is replaced by one comparing interval literals |
//! | `remote_values` | As `values`, from the unlisted table `remote_values` of the same columns, with work planned remotely as a SQL Connector plans it: the filter, unless it compares a Float or Double column; then the projection, or, under a filter left local, the columns of scalar types the local plan uses, in reverse order. A remote filter on a Blob column is unsupported. The remote filter is not evaluated: the rows are always `values`' two |
//! | anything else | Planning returns unsupported |
//!
//! A Data Source opened with the label `fail-open` fails to open with the
//! Data Source error a `fail` read returns, so that callers can check how
//! they map an error from opening.
//!
//! Every plan reads one non-null 64-bit integer column `value`. A planned read
//! checks it against the catalog's table `["test", "reads"]`, except that
//! `check-blocks` checks `["test", "block"]`, whose catalog read blocks.

use std::{
    collections::{HashMap, VecDeque},
    pin::Pin,
    sync::{
        Arc, Condvar, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, UNIX_EPOCH},
};

use crate::{
    Access, BinaryOperator, Catalog, Column, ColumnType, Component, ConnectionOptions, Connector,
    ConnectorDescriptor, ConnectorError, Constraint, ConstraintKind, DataSourceAccess,
    DiagnosticEntry, DiagnosticValue, ErrorClass, ErrorKind, ExecutableQueryResult,
    ExecutionCancel, ExecutionOutput, Executor, GenericErrorHandler, LibrarySettings, Listed,
    LiteralValue, LogicalExpression, LogicalExpressionKind, LogicalPlan, LogicalRelation,
    NameFilter, NamespacePath, OptionDescriptor, OptionValue, OptionValueType, Planner,
    PlanningError, PortableQuery, QueryPlan, Reported, RewriteContext, RewriteRule, RewriteRuleSet,
    Session, TableEntry, TableKind, TableMetadata, TableRecord, TableReference, UniqueKind,
    UnsupportedReason,
};
use analytics_types::{
    AnalyticsField, AnalyticsType, ArrayType, DecimalType, EnumType, MapType, StructType,
};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal32Array, Decimal64Array,
    Decimal128Array, Decimal256Array, DurationMicrosecondArray, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, IntervalMonthDayNanoArray, ListArray, MapArray,
    RecordBatch, StringArray, StructArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array, types::IntervalMonthDayNano,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, i256};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures_core::Stream;

/// What the test Data Source observed, shared with the test through its label.
#[derive(Debug, Default)]
pub struct Probe {
    /// Queries sent to the Data Source.
    pub sent: AtomicUsize,
    /// Reads stopped by cancellation or timeout.
    pub cancelled: AtomicUsize,
    /// Data Source streams released.
    pub released: AtomicUsize,
}

/// Returns the probe of the Data Sources opened with the `label` option.
pub fn probe(label: &str) -> Arc<Probe> {
    static PROBES: OnceLock<Mutex<HashMap<String, Arc<Probe>>>> = OnceLock::new();
    let mut probes = PROBES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    Arc::clone(probes.entry(label.to_owned()).or_default())
}

/// The test Connector.
pub struct TestConnector;

/// The table every planned read checks its schema against.
const READS: [&str; 2] = ["test", "reads"];
/// The unlisted table with a nullable column of every Analytics type, which
/// a values read is checked against.
const VALUES: [&str; 2] = ["test", "values"];

impl Connector for TestConnector {
    type Access = TestAccess;
    type Catalog = TestCatalog;
    type Planner = TestPlanner;
    type Executor = TestExecutor;
    type ErrorHandler = GenericErrorHandler<ConnectorError>;
    type Query = TestQuery;
    type Settings = ();

    fn settings(_options: &ConnectionOptions) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn descriptor() -> ConnectorDescriptor {
        ConnectorDescriptor {
            name: "test".to_owned(),
            version: "0.1.0".to_owned(),
            connectors: vec!["test".to_owned()],
            options: vec![
                OptionDescriptor {
                    key: "label".to_owned(),
                    secret: false,
                    required: true,
                    value_type: OptionValueType::String,
                    default: None,
                    description: "Names the probe that records what the source observed."
                        .to_owned(),
                },
                OptionDescriptor {
                    key: "token".to_owned(),
                    secret: true,
                    required: false,
                    value_type: OptionValueType::String,
                    default: None,
                    description: "A credential the source never reveals.".to_owned(),
                },
                OptionDescriptor {
                    key: "attempts".to_owned(),
                    secret: false,
                    required: false,
                    value_type: OptionValueType::Integer,
                    default: None,
                    description: "Accepted and unused, so callers can pass an integer option."
                        .to_owned(),
                },
                OptionDescriptor {
                    key: "verbose".to_owned(),
                    secret: false,
                    required: false,
                    value_type: OptionValueType::Boolean,
                    default: None,
                    description: "Accepted and unused, so callers can pass a boolean option."
                        .to_owned(),
                },
            ],
            access: TestAccess::description(),
        }
    }

    fn convert_column(
        column: &ArrayRef,
        _target: &AnalyticsType,
    ) -> Result<ArrayRef, ConnectorError> {
        Ok(Arc::clone(column))
    }
}

/// Direct access to the in-memory source: a Data Source and its sessions
/// share the probe their `label` option names.
pub struct TestAccess;

impl Access<TestConnector> for TestAccess {
    type Library = ();
    type DataSource = Arc<Probe>;
    type Session = Arc<Probe>;
    /// The source's errors arrive already classified.
    type Diagnostic = ConnectorError;

    fn description() -> DataSourceAccess {
        DataSourceAccess::Direct
    }

    fn open_library(_settings: &LibrarySettings) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn open_data_source(
        _library: &(),
        _connector: &str,
        options: ConnectionOptions,
        _connection_timeout: Option<Duration>,
    ) -> Result<Arc<Probe>, ConnectorError> {
        let Some(OptionValue::Plain(label)) = options.get("label") else {
            unreachable!("the descriptor requires a plain label");
        };
        if label == "fail-open" {
            return Err(source_failure());
        }
        Ok(probe(label))
    }

    fn open_session(data_source: &Arc<Probe>) -> Result<Arc<Probe>, ConnectorError> {
        Ok(Arc::clone(data_source))
    }

    fn component(_session: &Arc<Probe>) -> Option<Component> {
        None
    }

    fn error(diagnostic: ConnectorError, _class: Option<ErrorClass>) -> ConnectorError {
        diagnostic
    }
}

/// What a planned read does at the Data Source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Behavior {
    /// One row per batch, valued by its position.
    Batches(u32),
    /// One batch of this many rows, valued by their positions.
    Rows(u32),
    /// One batch of two rows: a fixed value of each column's Analytics type,
    /// then nulls.
    Values,
    /// As `Values`, in three rows: a decimal column holds the unscaled 1050,
    /// then -1050, then null; any other column a fixed value twice, then null.
    Decimals,
    Block,
    Fail,
    /// One row per batch, as `Batches`, then the error of `Fail`.
    FailAfter(u32),
    BreakConnection,
    Panic,
}

/// The test Connector's executable query: a behavior and the output schema.
#[derive(Clone, Debug, PartialEq)]
pub struct TestQuery {
    behavior: Behavior,
    schema: Schema,
}

impl PortableQuery for TestQuery {
    fn to_bytes(&self) -> Vec<u8> {
        let behavior = match self.behavior {
            Behavior::Batches(count) => format!("batches {count}"),
            Behavior::Rows(count) => format!("rows {count}"),
            Behavior::Values => "values".to_owned(),
            Behavior::Decimals => "decimals".to_owned(),
            Behavior::Block => "block".to_owned(),
            Behavior::Fail => "fail".to_owned(),
            Behavior::FailAfter(count) => format!("fail-after {count}"),
            Behavior::BreakConnection => "break-connection".to_owned(),
            Behavior::Panic => "panic".to_owned(),
        };
        let schema = serde_json::to_string(&self.schema).expect("a schema serializes");
        format!("{behavior}\n{schema}").into_bytes()
    }

    fn from_bytes(bytes: &[u8]) -> Result<Self, ConnectorError> {
        let invalid = || ConnectorError::new(ErrorKind::InvalidRequest, false, "not a test query");
        let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
        let (behavior, schema) = text.split_once('\n').ok_or_else(invalid)?;
        let behavior = match behavior.split_once(' ') {
            Some(("batches", count)) => Behavior::Batches(count.parse().map_err(|_| invalid())?),
            Some(("rows", count)) => Behavior::Rows(count.parse().map_err(|_| invalid())?),
            Some(("fail-after", count)) => {
                Behavior::FailAfter(count.parse().map_err(|_| invalid())?)
            }
            None if behavior == "values" => Behavior::Values,
            None if behavior == "decimals" => Behavior::Decimals,
            None if behavior == "block" => Behavior::Block,
            None if behavior == "fail" => Behavior::Fail,
            None if behavior == "break-connection" => Behavior::BreakConnection,
            None if behavior == "panic" => Behavior::Panic,
            _ => return Err(invalid()),
        };
        let schema = serde_json::from_str(schema).map_err(|_| invalid())?;
        Ok(Self { behavior, schema })
    }
}

/// Plans a whole read remotely; its binding selects the read's behavior.
pub struct TestPlanner;

/// What the binding selected for one planning call.
#[derive(Clone, Copy, Debug, Default)]
pub struct TestFacts {
    /// The read's behavior, or `None` when the binding names no behavior.
    behavior: Option<Behavior>,
    /// Whether a local filter is replaced by one an adapter cannot lower.
    unlowerable: bool,
    /// Whether the filter and the columns are read remotely where the test
    /// Data Source can (`remote_values`).
    remote: bool,
}

impl Planner<TestConnector> for TestPlanner {
    type Facts = TestFacts;

    fn planning_facts(
        _session: &Session<TestConnector>,
        offered_plan: &LogicalPlan,
    ) -> Result<(TableReference, TestFacts), PlanningError> {
        let reads = TableReference::new(names(&READS)).expect("fixture names are non-empty");
        let Some((table_binding, _)) = offered_plan.table_read() else {
            return Ok((reads, TestFacts::default()));
        };
        if matches!(table_binding.components(), [.., name] if name == "check-blocks") {
            let blocking = TableReference::new(names(&["test", "block"]))
                .expect("fixture names are non-empty");
            return Ok((
                blocking,
                TestFacts {
                    behavior: Some(Behavior::Batches(1)),
                    unlowerable: false,
                    remote: false,
                },
            ));
        }
        // A read checked against a table that is no longer readable, by
        // permission (`secret`) or because it is hidden (`hidden`).
        if let [check, name] = table_binding.components()
            && check == "checks"
            && matches!(name.as_str(), "secret" | "hidden")
        {
            return Ok((
                TableReference::new(names(&["test", name])).expect("fixture names are non-empty"),
                TestFacts {
                    behavior: Some(Behavior::Batches(1)),
                    unlowerable: false,
                    remote: false,
                },
            ));
        }
        if matches!(table_binding.components(), [.., name] if name == "remote_values") {
            return Ok((
                TableReference::new(names(&VALUES)).expect("fixture names are non-empty"),
                TestFacts {
                    behavior: Some(Behavior::Values),
                    unlowerable: false,
                    remote: true,
                },
            ));
        }
        if matches!(table_binding.components(), [.., name] if name == "unlowerable") {
            return Ok((
                reads,
                TestFacts {
                    behavior: Some(Behavior::Batches(2)),
                    unlowerable: true,
                    remote: false,
                },
            ));
        }
        let behavior = match table_binding.components() {
            [name, count] if name == "batches" => {
                Some(Behavior::Batches(count.parse().map_err(|_| {
                    ConnectorError::new(ErrorKind::InvalidRequest, false, "invalid batch count")
                })?))
            }
            [name, count] if name == "rows" => {
                Some(Behavior::Rows(count.parse().map_err(|_| {
                    ConnectorError::new(ErrorKind::InvalidRequest, false, "invalid row count")
                })?))
            }
            [name, count] if name == "fail-after" => {
                Some(Behavior::FailAfter(count.parse().map_err(|_| {
                    ConnectorError::new(ErrorKind::InvalidRequest, false, "invalid batch count")
                })?))
            }
            [.., name] if name == "values" => Some(Behavior::Values),
            [.., name] if name == "decimals" => Some(Behavior::Decimals),
            [.., name] if name == "block" => Some(Behavior::Block),
            [.., name] if name == "fail" => Some(Behavior::Fail),
            [.., name] if name == "break-connection" => Some(Behavior::BreakConnection),
            [.., name] if name == "panic" => Some(Behavior::Panic),
            [.., name] if name == "panic-planning" => {
                panic!("the test connector panicked in planning")
            }
            [.., name] if name == "break-connection-planning" => {
                return Err(PlanningError::Connector(ConnectorError::new(
                    ErrorKind::Connection,
                    true,
                    "the test connection broke while planning",
                )));
            }
            _ => None,
        };
        // A values read is checked against the table of every type.
        let table = if matches!(behavior, Some(Behavior::Values | Behavior::Decimals)) {
            TableReference::new(names(&VALUES)).expect("fixture names are non-empty")
        } else {
            reads
        };
        Ok((
            table,
            TestFacts {
                behavior,
                unlowerable: false,
                remote: false,
            },
        ))
    }

    fn rewrite_rules() -> RewriteRuleSet<TestFacts> {
        let mut rules = RewriteRuleSet::new();
        rules.push(UnlowerableLocalFilter);
        rules.push(RemoteFilter);
        rules.push(RemoteColumns);
        rules
    }

    fn generate_query(
        remote_plan: &LogicalPlan,
        facts: &TestFacts,
    ) -> Result<ExecutableQueryResult<TestQuery>, PlanningError> {
        Ok(match &facts.behavior {
            Some(_) if facts.remote && compares_binary_remotely(remote_plan) => {
                ExecutableQueryResult::Unsupported {
                    reason: "the test Data Source compares no binary values remotely".to_owned(),
                }
            }
            Some(behavior) if facts.remote => ExecutableQueryResult::Executable(TestQuery {
                behavior: *behavior,
                schema: remote_plan.output_schema().to_arrow(),
            }),
            Some(behavior) if matches!(remote_plan.relation(), LogicalRelation::Read { .. }) => {
                ExecutableQueryResult::Executable(TestQuery {
                    behavior: *behavior,
                    schema: remote_plan.output_schema().to_arrow(),
                })
            }
            Some(_) => ExecutableQueryResult::Unsupported {
                reason: "the test connector plans only table reads".to_owned(),
            },
            None => ExecutableQueryResult::Unsupported {
                reason: "the test connector does not know this table".to_owned(),
            },
        })
    }
}

/// Replaces the condition of a local filter with `interval = interval` when
/// the binding asks for it, so the local plan carries a literal adapters do
/// not lower. It exists to test adapters' rejection of a planned result.
struct UnlowerableLocalFilter;

impl RewriteRule<TestFacts> for UnlowerableLocalFilter {
    fn id(&self) -> &'static str {
        "test.unlowerable-local-filter"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        context: RewriteContext<'_, TestFacts>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan().filter(|_| context.metadata.unlowerable) else {
            return Ok(plan);
        };
        let LogicalRelation::Project {
            input,
            expressions,
            output_mapping,
        } = local.relation()
        else {
            return Ok(plan);
        };
        let LogicalRelation::Filter { input, .. } = input.as_ref() else {
            return Ok(plan);
        };
        let interval = || LogicalExpression {
            data_type: AnalyticsType::Interval,
            nullable: false,
            kind: LogicalExpressionKind::Literal(LiteralValue::Interval {
                months: 1,
                days: 0,
                nanoseconds: 0,
            }),
        };
        let condition = LogicalExpression {
            data_type: AnalyticsType::Boolean,
            nullable: false,
            kind: LogicalExpressionKind::Binary {
                operator: BinaryOperator::Equal,
                left: Box::new(interval()),
                right: Box::new(interval()),
            },
        };
        let relation = LogicalRelation::Project {
            input: Box::new(LogicalRelation::Filter {
                input: input.clone(),
                condition,
            }),
            expressions: expressions.clone(),
            output_mapping: output_mapping.clone(),
        };
        let local_plan = local
            .clone()
            .with_root(relation, local.output_names().to_vec());
        Ok(QueryPlan::new(plan.remote_plan().clone(), Some(local_plan)))
    }
}

/// Moves the offered filter into the remote plan for `remote_values`, unless
/// it compares a Float or Double column, as a SQL Connector moves a filter its
/// Data Source can run. It exists to test adapters' complete pushdown and
/// their local plans over a remote output other than the base schema.
struct RemoteFilter;

impl RewriteRule<TestFacts> for RemoteFilter {
    fn id(&self) -> &'static str {
        "test.remote-filter"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        context: RewriteContext<'_, TestFacts>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan().filter(|_| context.metadata.remote) else {
            return Ok(plan);
        };
        let remote = plan.remote_plan();
        let (project, filter) = match local.relation() {
            LogicalRelation::Project {
                input,
                expressions,
                output_mapping,
            } => (Some((expressions, output_mapping)), input.as_ref()),
            relation => (None, relation),
        };
        let LogicalRelation::Filter { input, condition } = filter else {
            return Ok(plan);
        };
        let LogicalRelation::RemoteResult { output_schema, .. } = input.as_ref() else {
            return Ok(plan);
        };
        let mut positions = Vec::new();
        field_positions(condition, &mut positions);
        if !matches!(remote.relation(), LogicalRelation::Read { .. })
            || positions.iter().any(|position| {
                matches!(
                    output_schema.fields()[*position].data_type(),
                    AnalyticsType::Float | AnalyticsType::Double
                )
            })
        {
            return Ok(plan);
        }
        let output_names = match project {
            Some(_) => remote.output_names(),
            None => local.output_names(),
        };
        let remote_plan = remote.clone().with_root(
            LogicalRelation::Filter {
                input: Box::new(remote.relation().clone()),
                condition: condition.clone(),
            },
            output_names.to_vec(),
        );
        let local_plan = project.map(|(expressions, output_mapping)| {
            local.clone().with_root(
                LogicalRelation::Project {
                    input: input.clone(),
                    expressions: expressions.clone(),
                    output_mapping: output_mapping.clone(),
                },
                local.output_names().to_vec(),
            )
        });
        Ok(QueryPlan::new(remote_plan, local_plan))
    }
}

/// Moves the columns into the remote plan for `remote_values`: a local
/// projection that is all the local work left moves whole, which completes
/// the pushdown. Under a local filter, the remote plan projects the columns
/// the local plan uses, in reverse order of the base schema, and the local
/// plan's references are remapped to them; this happens only when every such
/// column has a scalar type, whose Substrait schema has one name. It exists to
/// test adapters' local plans over a remote output whose positions and order
/// differ from the base schema's, with a column only the local filter uses.
struct RemoteColumns;

impl RewriteRule<TestFacts> for RemoteColumns {
    fn id(&self) -> &'static str {
        "test.remote-columns"
    }

    fn rewrite(
        &self,
        plan: QueryPlan,
        context: RewriteContext<'_, TestFacts>,
    ) -> Result<QueryPlan, PlanningError> {
        let Some(local) = plan.local_plan().filter(|_| context.metadata.remote) else {
            return Ok(plan);
        };
        let LogicalRelation::Project {
            input,
            expressions,
            output_mapping,
        } = local.relation()
        else {
            return Ok(plan);
        };
        let remote = plan.remote_plan();
        let (leaf, condition) = match input.as_ref() {
            LogicalRelation::Filter { input, condition } => (input.as_ref(), Some(condition)),
            relation => (relation, None),
        };
        let LogicalRelation::RemoteResult { output_schema, .. } = leaf else {
            return Ok(plan);
        };
        let Some(condition) = condition else {
            let remote_plan = remote.clone().with_root(
                LogicalRelation::Project {
                    input: Box::new(remote.relation().clone()),
                    expressions: expressions.clone(),
                    output_mapping: output_mapping.clone(),
                },
                local.output_names().to_vec(),
            );
            return Ok(QueryPlan::new(remote_plan, None));
        };
        let LogicalRelation::Read {
            substrait_schema, ..
        } = remote.relation()
        else {
            return Ok(plan);
        };
        let fields = output_schema.fields();
        let width = fields.len();
        let mut used = Vec::new();
        field_positions(condition, &mut used);
        for expression in expressions {
            field_positions(expression, &mut used);
        }
        used.extend(
            output_mapping
                .iter()
                .filter_map(|position| usize::try_from(*position).ok())
                .filter(|position| *position < width),
        );
        used.sort_unstable();
        used.dedup();
        used.reverse();
        let Some(base_types) = substrait_schema.r#struct.as_ref() else {
            return Ok(plan);
        };
        if used.iter().any(|position| {
            matches!(
                fields[*position].data_type(),
                AnalyticsType::Array(_) | AnalyticsType::Map(_) | AnalyticsType::Struct(_)
            )
        }) {
            return Ok(plan);
        }
        let names: Vec<String> = used
            .iter()
            .map(|position| fields[*position].name().to_owned())
            .collect();
        let remote_plan = remote.clone().with_root(
            LogicalRelation::Project {
                input: Box::new(remote.relation().clone()),
                expressions: used
                    .iter()
                    .map(|position| LogicalExpression {
                        data_type: fields[*position].data_type().clone(),
                        nullable: fields[*position].is_nullable(),
                        kind: LogicalExpressionKind::Field {
                            position: *position,
                        },
                    })
                    .collect(),
                output_mapping: (width..width + used.len())
                    .map(|position| i32::try_from(position).expect("a schema fits i32"))
                    .collect(),
            },
            names.clone(),
        );
        let remote_result = LogicalRelation::RemoteResult {
            substrait_schema: substrait::proto::NamedStruct {
                names,
                r#struct: Some(substrait::proto::r#type::Struct {
                    types: used
                        .iter()
                        .map(|position| base_types.types[*position].clone())
                        .collect(),
                    ..base_types.clone()
                }),
            },
            output_schema: remote_plan.output_schema().clone(),
        };
        let remap = |position: usize| {
            used.iter()
                .position(|used| *used == position)
                .expect("every referenced column is read remotely")
        };
        let local_relation = LogicalRelation::Project {
            input: Box::new(LogicalRelation::Filter {
                input: Box::new(remote_result),
                condition: remap_fields(condition, &remap),
            }),
            expressions: expressions
                .iter()
                .map(|expression| remap_fields(expression, &remap))
                .collect(),
            output_mapping: output_mapping
                .iter()
                .map(|position| {
                    let position = usize::try_from(*position).expect("a validated emit");
                    let mapped = if position < width {
                        remap(position)
                    } else {
                        position - width + used.len()
                    };
                    i32::try_from(mapped).expect("a schema fits i32")
                })
                .collect(),
        };
        let local_plan = local
            .clone()
            .with_root(local_relation, local.output_names().to_vec());
        Ok(QueryPlan::new(remote_plan, Some(local_plan)))
    }
}

/// Appends the input positions an expression references.
fn field_positions(expression: &LogicalExpression, positions: &mut Vec<usize>) {
    match &expression.kind {
        LogicalExpressionKind::Field { position } => positions.push(*position),
        LogicalExpressionKind::Literal(_) => {}
        LogicalExpressionKind::Unary { operand, .. } => field_positions(operand, positions),
        LogicalExpressionKind::Binary { left, right, .. } => {
            field_positions(left, positions);
            field_positions(right, positions);
        }
        LogicalExpressionKind::UnsupportedScalarFunction { arguments, .. } => {
            for argument in arguments {
                field_positions(argument, positions);
            }
        }
    }
}

/// Returns an expression whose input positions `remap` replaces.
fn remap_fields(
    expression: &LogicalExpression,
    remap: &impl Fn(usize) -> usize,
) -> LogicalExpression {
    let kind = match &expression.kind {
        LogicalExpressionKind::Field { position } => LogicalExpressionKind::Field {
            position: remap(*position),
        },
        LogicalExpressionKind::Literal(value) => LogicalExpressionKind::Literal(value.clone()),
        LogicalExpressionKind::Unary { operator, operand } => LogicalExpressionKind::Unary {
            operator: *operator,
            operand: Box::new(remap_fields(operand, remap)),
        },
        LogicalExpressionKind::Binary {
            operator,
            left,
            right,
        } => LogicalExpressionKind::Binary {
            operator: *operator,
            left: Box::new(remap_fields(left, remap)),
            right: Box::new(remap_fields(right, remap)),
        },
        LogicalExpressionKind::UnsupportedScalarFunction {
            uri,
            name,
            arguments,
        } => LogicalExpressionKind::UnsupportedScalarFunction {
            uri: uri.clone(),
            name: name.clone(),
            arguments: arguments
                .iter()
                .map(|argument| remap_fields(argument, remap))
                .collect(),
        },
    };
    LogicalExpression {
        data_type: expression.data_type.clone(),
        nullable: expression.nullable,
        kind,
    }
}

/// Whether a remote plan's filter compares a Blob column, which the test
/// Data Source of `remote_values` cannot run.
fn compares_binary_remotely(remote_plan: &LogicalPlan) -> bool {
    let mut relation = remote_plan.relation();
    loop {
        match relation {
            LogicalRelation::Project { input, .. } => relation = input,
            LogicalRelation::Filter { input, condition } => {
                let LogicalRelation::Read { base_schema, .. } = input.as_ref() else {
                    return false;
                };
                let mut positions = Vec::new();
                field_positions(condition, &mut positions);
                return positions.iter().any(|position| {
                    matches!(
                        base_schema.fields()[*position].data_type(),
                        AnalyticsType::Blob
                    )
                });
            }
            LogicalRelation::Read { .. } | LogicalRelation::RemoteResult { .. } => return false,
        }
    }
}

/// Runs a test query; the query counts as sent at its first pull.
pub struct TestExecutor;

impl Executor<TestConnector> for TestExecutor {
    fn run(
        session: &Session<TestConnector>,
        query: &TestQuery,
    ) -> Result<ExecutionOutput, ConnectorError> {
        let probe = session.access();
        let stop = Arc::new(Stop::default());
        let stream = TestStream {
            behavior: query.behavior,
            produced: 0,
            started: false,
            schema: Arc::new(query.schema.clone()),
            probe: Arc::clone(probe),
            stop: Arc::clone(&stop),
        };
        let cancel = TestCancel {
            probe: Arc::clone(probe),
            stop,
        };
        Ok(ExecutionOutput::new(Box::pin(stream), Arc::new(cancel)))
    }
}

/// Whether the read was asked to stop, with a signal for a blocked pull.
#[derive(Default)]
struct Stop {
    stopped: Mutex<bool>,
    signal: Condvar,
}

impl Stop {
    /// Blocks until the read is stopped and returns the source's error.
    fn wait(&self) -> ConnectorError {
        let mut stopped = self
            .stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !*stopped {
            stopped = self
                .signal
                .wait(stopped)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        ConnectorError::new(ErrorKind::DataSource, false, "the test source stopped")
    }
}

/// A Data Source error carrying a source code, a message, and diagnostics.
fn source_failure() -> ConnectorError {
    ConnectorError::new(ErrorKind::DataSource, true, "the test source failed")
        .with_data_source_error(
            Some("40001".to_owned()),
            Some("could not serialize\0access".to_owned()),
        )
        .with_diagnostics([
            DiagnosticEntry::new("vendor_code", DiagnosticValue::I32(-7)),
            DiagnosticEntry::new("detail", DiagnosticValue::Utf8("first".to_owned())),
            DiagnosticEntry::new("detail", DiagnosticValue::Bytes(vec![0, 1, 2])),
        ])
}

struct TestCancel {
    probe: Arc<Probe>,
    stop: Arc<Stop>,
}

impl ExecutionCancel for TestCancel {
    fn cancel(&self) -> Result<(), ConnectorError> {
        let mut stopped = self
            .stop
            .stopped
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !*stopped {
            *stopped = true;
            self.probe.cancelled.fetch_add(1, Ordering::SeqCst);
        }
        self.stop.signal.notify_all();
        Ok(())
    }
}

/// `value` in each `valid` row and null in the others.
fn each<T: Copy>(valid: &[bool], value: T) -> Vec<Option<T>> {
    valid.iter().map(|&valid| valid.then_some(value)).collect()
}

/// A column of the decimal `field` with each unscaled value in its storage
/// width, or `None` if `field` is not a decimal.
fn decimal_sample(field: &Field, values: &[Option<i32>]) -> Option<ArrayRef> {
    let invalid = "a declared decimal type is valid";
    let values = values.iter().copied();
    Some(match *field.data_type() {
        DataType::Decimal32(precision, scale) => Arc::new(
            Decimal32Array::from_iter(values)
                .with_precision_and_scale(precision, scale)
                .expect(invalid),
        ),
        DataType::Decimal64(precision, scale) => Arc::new(
            Decimal64Array::from_iter(values.map(|value| value.map(i64::from)))
                .with_precision_and_scale(precision, scale)
                .expect(invalid),
        ),
        DataType::Decimal128(precision, scale) => Arc::new(
            Decimal128Array::from_iter(values.map(|value| value.map(i128::from)))
                .with_precision_and_scale(precision, scale)
                .expect(invalid),
        ),
        DataType::Decimal256(precision, scale) => Arc::new(
            Decimal256Array::from_iter(values.map(|value| value.map(i256::from)))
                .with_precision_and_scale(precision, scale)
                .expect(invalid),
        ),
        _ => return None,
    })
}

/// A column of `field` with a fixed value of its Analytics type in each
/// `valid` row and null in the others.
///
/// A nested value holds one element, entry, or field value, each a fixed
/// value of its own type; a struct's fields hold values in its null rows too,
/// since a field may be non-null.
fn sample(field: &Field, valid: &[bool]) -> ArrayRef {
    let rows = valid.len();
    let nulls = Some(NullBuffer::from(valid.to_vec()));
    let data_type = AnalyticsField::try_from_arrow(field)
        .expect("test plans carry Analytics types")
        .data_type()
        .clone();
    // One child value per valid row, and offsets that give each valid row
    // one of them.
    let children = valid.iter().filter(|&&valid| valid).count();
    let offsets = || OffsetBuffer::from_lengths(valid.iter().map(|&valid| usize::from(valid)));
    match (data_type, field.data_type()) {
        (AnalyticsType::Boolean, _) => Arc::new(BooleanArray::from_iter(each(valid, true))),
        (AnalyticsType::Byte, _) => Arc::new(Int8Array::from_iter(each(valid, 7))),
        (AnalyticsType::SmallInt, _) => Arc::new(Int16Array::from_iter(each(valid, 7))),
        (AnalyticsType::Year, _) => Arc::new(Int16Array::from_iter(each(valid, 2026))),
        (AnalyticsType::Int, _) => Arc::new(Int32Array::from_iter(each(valid, 42))),
        (AnalyticsType::BigInt, _) => Arc::new(Int64Array::from_iter(each(valid, 42))),
        (AnalyticsType::UnsignedByte, _) => Arc::new(UInt8Array::from_iter(each(valid, 7))),
        (AnalyticsType::UnsignedSmallInt, _) => Arc::new(UInt16Array::from_iter(each(valid, 7))),
        (AnalyticsType::UnsignedInt, _) => Arc::new(UInt32Array::from_iter(each(valid, 42))),
        (AnalyticsType::UnsignedBigInt, _) => Arc::new(UInt64Array::from_iter(each(valid, 42))),
        (AnalyticsType::Float, _) => Arc::new(Float32Array::from_iter(each(valid, 0.5))),
        (AnalyticsType::Double, _) => Arc::new(Float64Array::from_iter(each(valid, 2.5))),
        // The unscaled 1050 in the decimal's storage width.
        (AnalyticsType::Decimal(_), _) => {
            decimal_sample(field, &each(valid, 1050)).expect("the field is a decimal")
        }
        (AnalyticsType::Text, _) => Arc::new(StringArray::from_iter(each(valid, "text"))),
        (AnalyticsType::Uuid, _) => Arc::new(StringArray::from_iter(each(
            valid,
            "6f1e1c2a-0000-4000-8000-000000000001",
        ))),
        (AnalyticsType::Json, _) => Arc::new(StringArray::from_iter(each(valid, "{\"a\":1}"))),
        (AnalyticsType::Enum(members), _) => {
            let first = members.members()[0].as_str();
            Arc::new(StringArray::from_iter(each(valid, first)))
        }
        (AnalyticsType::TimeWithTimeZone, _) => {
            Arc::new(StringArray::from_iter(each(valid, "10:00:00+09")))
        }
        (AnalyticsType::Blob, _) => Arc::new(BinaryArray::from_iter(each(valid, &[1u8, 2][..]))),
        // 2026-01-02, 10:20:30.123456, and 2026-01-02 10:20:30.
        (AnalyticsType::Date, _) => Arc::new(Date32Array::from_iter(each(valid, 20_455))),
        (AnalyticsType::Time, _) => Arc::new(Time64MicrosecondArray::from_iter(each(
            valid,
            37_230_123_456,
        ))),
        (AnalyticsType::Timestamp, _) => Arc::new(TimestampMicrosecondArray::from_iter(each(
            valid,
            1_767_349_230_000_000,
        ))),
        (AnalyticsType::TimestampTz, _) => Arc::new(
            TimestampMicrosecondArray::from_iter(each(valid, 1_767_349_230_000_000))
                .with_timezone("UTC"),
        ),
        (AnalyticsType::Duration, _) => {
            Arc::new(DurationMicrosecondArray::from_iter(each(valid, 3_000_000)))
        }
        (AnalyticsType::Interval, _) => Arc::new(IntervalMonthDayNanoArray::from_iter(each(
            valid,
            IntervalMonthDayNano::new(1, 2, 3_000_000_000),
        ))),
        (AnalyticsType::Array(_), DataType::List(element)) => Arc::new(ListArray::new(
            Arc::clone(element),
            offsets(),
            sample(element, &vec![true; children]),
            nulls,
        )),
        (AnalyticsType::Map(_), DataType::Map(entries, ordered)) => {
            let DataType::Struct(fields) = entries.data_type() else {
                unreachable!("map entries are a struct");
            };
            let entry_values = fields
                .iter()
                .map(|field| sample(field, &vec![true; children]))
                .collect();
            Arc::new(MapArray::new(
                Arc::clone(entries),
                offsets(),
                StructArray::new(fields.clone(), entry_values, None),
                nulls,
                *ordered,
            ))
        }
        (AnalyticsType::Struct(_), DataType::Struct(fields)) => {
            let values = fields
                .iter()
                .map(|field| sample(field, &vec![true; rows]))
                .collect();
            Arc::new(StructArray::new(fields.clone(), values, nulls))
        }
        (data_type, _) => unreachable!("{data_type:?} is stored as its Arrow type"),
    }
}

struct TestStream {
    behavior: Behavior,
    produced: u32,
    started: bool,
    schema: SchemaRef,
    probe: Arc<Probe>,
    stop: Arc<Stop>,
}

impl TestStream {
    /// A batch whose rows hold the values `first` up to `first + rows`.
    fn batch(&self, first: u32, rows: u32) -> RecordBatch {
        let values: Vec<i64> = (first..first + rows).map(i64::from).collect();
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|_| Arc::new(Int64Array::from(values.clone())) as ArrayRef)
            .collect();
        RecordBatch::try_new(Arc::clone(&self.schema), columns)
            .expect("test plans have only 64-bit integer columns")
    }
}

impl Stream for TestStream {
    type Item = Result<RecordBatch, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if !this.started {
            this.started = true;
            this.probe.sent.fetch_add(1, Ordering::SeqCst);
        }
        match this.behavior {
            Behavior::Batches(count) | Behavior::FailAfter(count) if this.produced < count => {
                let batch = this.batch(this.produced, 1);
                this.produced += 1;
                Poll::Ready(Some(Ok(batch)))
            }
            Behavior::Rows(count) if this.produced == 0 => {
                this.produced = 1;
                Poll::Ready(Some(Ok(this.batch(0, count))))
            }
            Behavior::Values if this.produced == 0 => {
                this.produced = 1;
                let columns = this
                    .schema
                    .fields()
                    .iter()
                    .map(|field| sample(field, &[true, false]))
                    .collect();
                Poll::Ready(Some(Ok(RecordBatch::try_new(
                    Arc::clone(&this.schema),
                    columns,
                )
                .expect("samples follow the schema"))))
            }
            Behavior::Decimals if this.produced == 0 => {
                this.produced = 1;
                let columns = this
                    .schema
                    .fields()
                    .iter()
                    .map(|field| {
                        decimal_sample(field, &[Some(1050), Some(-1050), None])
                            .unwrap_or_else(|| sample(field, &[true, true, false]))
                    })
                    .collect();
                Poll::Ready(Some(Ok(RecordBatch::try_new(
                    Arc::clone(&this.schema),
                    columns,
                )
                .expect("samples follow the schema"))))
            }
            Behavior::Batches(_) | Behavior::Rows(_) | Behavior::Values | Behavior::Decimals => {
                Poll::Ready(None)
            }
            Behavior::Block => Poll::Ready(Some(Err(this.stop.wait()))),
            Behavior::Fail | Behavior::FailAfter(_) => Poll::Ready(Some(Err(source_failure()))),
            Behavior::BreakConnection => Poll::Ready(Some(Err(ConnectorError::new(
                ErrorKind::Connection,
                true,
                "the test connection broke",
            )))),
            Behavior::Panic => panic!("the test connector panicked in a pull"),
        }
    }
}

impl Drop for TestStream {
    fn drop(&mut self) {
        self.probe.released.fetch_add(1, Ordering::SeqCst);
    }
}

/// The test Data Source's catalog: a fixed fixture plus names that select a
/// behavior.
///
/// Namespaces `["test", "public"]` and `["test", "sales"]` are listed, and
/// `["test", "restricted"]` cannot be read. Filters match a namespace's last
/// name. Tables:
///
/// | Table (last name) | Listed in | Table metadata request |
/// | --- | --- | --- |
/// | `orders` | `public`, as a table | Complete: every column type state and constraint kind |
/// | `order_view` | `public`, as a view | Complete, with nothing offered beyond columns |
/// | `events` | `sales`, as another kind | Incomplete: every item that can be missing is missing |
/// | `reads` | — | Complete: the one `value` column every planned read checks |
/// | `missing` | — | Does not exist |
/// | `secret` | — | Could not be read |
///
/// A name `block`, `fail`, or `panic` in a filter or a table metadata request
/// makes the read, after the items before it, block until stopped, fail with
/// a Data Source error, or panic.
///
/// A catalog read counts as sent at its first pull.
pub struct TestCatalog;

/// The test source metadata: which fixture table was read.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, schemars::JsonSchema)]
pub struct TestTable {
    pub table: Vec<String>,
    pub fixture: TestFixture,
    /// A source attribute that table metadata does not hold, such as a
    /// comment; the catalog reads none.
    pub note: Option<String>,
}

/// The fixture tables that exist and can be read.
///
/// The `orders` variants are later observations of `orders` for comparison:
/// a renamed column, the table dropped and re-created with the same column
/// identifiers, and a read that could not see every item.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TestFixture {
    Orders,
    OrdersRenamed,
    OrdersRecreated,
    OrdersPartial,
    OrderView,
    Events,
    Reads,
    Values,
}

impl TestTable {
    /// The table metadata of this fixture; the test connector has no
    /// settings that change it.
    pub fn to_table_metadata(&self) -> TableMetadata {
        let table = TableReference::new(self.table.clone()).expect("fixture names are non-empty");
        match self.fixture {
            TestFixture::Orders
            | TestFixture::OrdersRenamed
            | TestFixture::OrdersRecreated
            | TestFixture::OrdersPartial => orders(table, self.fixture),
            TestFixture::OrderView => TableMetadata::new(
                table,
                TableKind::View,
                Reported::NotOffered,
                vec![column(
                    "id",
                    1,
                    Reported::NotOffered,
                    ColumnType::Mapped {
                        data_source_type: "int8".to_owned(),
                        analytics_type: AnalyticsType::BigInt,
                    },
                )],
                false,
                Reported::NotOffered,
            ),
            TestFixture::Reads => TableMetadata::new(
                table,
                TableKind::Table,
                Reported::NotOffered,
                vec![column(
                    "value",
                    1,
                    Reported::NotOffered,
                    ColumnType::Mapped {
                        data_source_type: "int8".to_owned(),
                        analytics_type: AnalyticsType::BigInt,
                    },
                )],
                false,
                Reported::NotOffered,
            ),
            TestFixture::Values => TableMetadata::new(
                table,
                TableKind::Table,
                Reported::NotOffered,
                every_type()
                    .into_iter()
                    .zip(1..)
                    .map(|((name, analytics_type), ordinal)| Column {
                        name: name.to_owned(),
                        ordinal,
                        nullable: true,
                        source_id: Reported::NotOffered,
                        ty: ColumnType::Mapped {
                            data_source_type: name.to_owned(),
                            analytics_type,
                        },
                    })
                    .collect(),
                false,
                Reported::NotOffered,
            ),
            TestFixture::Events => TableMetadata::new(
                table,
                TableKind::Other("partitioned table".to_owned()),
                Reported::Missing {
                    reason: "the table identifier is not readable".to_owned(),
                },
                vec![column(
                    "payload",
                    1,
                    Reported::Missing {
                        reason: "the column identifier is not readable".to_owned(),
                    },
                    ColumnType::Unread {
                        reason: "the column type is not readable".to_owned(),
                    },
                )],
                true,
                Reported::Missing {
                    reason: "the constraints are not readable".to_owned(),
                },
            ),
        }
    }
}

/// The columns of the `values` table: one of every Analytics type, named
/// as adapters' tests name them. A Decimal is `(10, 2)`, `(9, 2)` for `d32`,
/// `(38, 2)` for `d128`, or `(10, -2)` for `neg`, one of each storage width
/// an adapter reads; an Array holds Text, a Map maps Text to BigInt, a Struct
/// has one BigInt field `f`, and an Enum has the members `pending` and `done`.
fn every_type() -> Vec<(&'static str, AnalyticsType)> {
    let decimal = |precision, scale| {
        AnalyticsType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal type"))
    };
    vec![
        ("b", AnalyticsType::Boolean),
        ("i8", AnalyticsType::Byte),
        ("i16", AnalyticsType::SmallInt),
        ("i32", AnalyticsType::Int),
        ("i64", AnalyticsType::BigInt),
        ("u8", AnalyticsType::UnsignedByte),
        ("u16", AnalyticsType::UnsignedSmallInt),
        ("u32", AnalyticsType::UnsignedInt),
        ("u64", AnalyticsType::UnsignedBigInt),
        ("f32", AnalyticsType::Float),
        ("f64", AnalyticsType::Double),
        ("d32", decimal(9, 2)),
        ("dec", decimal(10, 2)),
        ("d128", decimal(38, 2)),
        ("neg", decimal(10, -2)),
        ("txt", AnalyticsType::Text),
        ("blb", AnalyticsType::Blob),
        ("d", AnalyticsType::Date),
        ("t", AnalyticsType::Time),
        ("ts", AnalyticsType::Timestamp),
        ("tstz", AnalyticsType::TimestampTz),
        ("dur", AnalyticsType::Duration),
        ("iv", AnalyticsType::Interval),
        ("u", AnalyticsType::Uuid),
        ("j", AnalyticsType::Json),
        ("y", AnalyticsType::Year),
        ("tz", AnalyticsType::TimeWithTimeZone),
        (
            "e",
            AnalyticsType::Enum(EnumType::new(names(&["pending", "done"]))),
        ),
        (
            "arr",
            AnalyticsType::Array(ArrayType::new(AnalyticsType::Text, true)),
        ),
        (
            "m",
            AnalyticsType::Map(MapType::new(
                AnalyticsType::Text,
                AnalyticsType::BigInt,
                true,
            )),
        ),
        (
            "st",
            AnalyticsType::Struct(StructType::new(vec![AnalyticsField::new(
                "f",
                AnalyticsType::BigInt,
                true,
            )])),
        ),
    ]
}

fn column(name: &str, ordinal: u32, source_id: Reported<String>, ty: ColumnType) -> Column {
    Column {
        name: name.to_owned(),
        ordinal,
        nullable: ordinal != 1,
        source_id,
        ty,
    }
}

fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn orders(table: TableReference, fixture: TestFixture) -> TableMetadata {
    let mapped = |data_source_type: &str, analytics_type| ColumnType::Mapped {
        data_source_type: data_source_type.to_owned(),
        analytics_type,
    };
    let id = |value: &str| Reported::Value(value.to_owned());
    fn missing<T>() -> Reported<T> {
        Reported::Missing {
            reason: "permission denied".to_owned(),
        }
    }
    let (source_id, id_column_source_id, amount) = match fixture {
        TestFixture::OrdersRenamed => (id("16384"), id("1"), "total"),
        TestFixture::OrdersRecreated => (id("16999"), id("1"), "price"),
        TestFixture::OrdersPartial => (missing(), missing(), "amount"),
        _ => (id("16384"), id("1"), "amount"),
    };
    let constraints = Reported::Value(vec![
        Constraint {
            name: "orders_pkey".to_owned(),
            enforced: true,
            kind: ConstraintKind::PrimaryKey {
                columns: names(&["id"]),
            },
        },
        Constraint {
            name: "orders_reference_key".to_owned(),
            enforced: true,
            kind: ConstraintKind::Unique {
                columns: names(&["reference"]),
                kind: UniqueKind::Index,
                condition: Some("(amount > 0)".to_owned()),
            },
        },
        Constraint {
            name: "orders_customer_fkey".to_owned(),
            enforced: false,
            kind: ConstraintKind::ForeignKey {
                columns: names(&["id"]),
                referenced_table: TableReference::new(names(&["test", "public", "customers"]))
                    .expect("fixture names are non-empty"),
                referenced_columns: names(&["customer_id"]),
            },
        },
        Constraint {
            name: "orders_amount_check".to_owned(),
            enforced: true,
            kind: ConstraintKind::Check {
                expression: "(amount >= 0)".to_owned(),
            },
        },
    ]);
    TableMetadata::new(
        table,
        TableKind::Table,
        source_id,
        vec![
            column(
                "id",
                1,
                id_column_source_id,
                mapped("int8", AnalyticsType::BigInt),
            ),
            column(
                amount,
                2,
                id("2"),
                mapped(
                    "numeric(10,2)",
                    AnalyticsType::Decimal(DecimalType::new(10, 2).expect("a valid decimal")),
                ),
            ),
            column("reference", 3, id("3"), mapped("uuid", AnalyticsType::Uuid)),
            column(
                "tags",
                4,
                id("4"),
                mapped(
                    "_text",
                    AnalyticsType::Array(ArrayType::new(AnalyticsType::Text, true)),
                ),
            ),
            column(
                "area",
                5,
                id("5"),
                ColumnType::Unsupported {
                    data_source_type: "geometry".to_owned(),
                    reason: UnsupportedReason::NotMapped,
                },
            ),
        ],
        false,
        match fixture {
            TestFixture::OrdersPartial => missing(),
            _ => constraints,
        },
    )
}

/// One step of a catalog read.
enum CatalogStep<T> {
    Item(T),
    Block,
    Fail,
    Panic,
}

/// The step a behavior name selects, if it is one.
fn behavior_step<T>(name: &str) -> Option<CatalogStep<T>> {
    match name {
        "block" => Some(CatalogStep::Block),
        "fail" => Some(CatalogStep::Fail),
        "panic" => Some(CatalogStep::Panic),
        _ => None,
    }
}

fn matches(filter: &NameFilter, name: &str) -> bool {
    filter.as_ref().is_none_or(|names| names.contains(name))
}

/// The behavior steps a filter selects, after the listed items.
fn filter_steps<T>(filter: &NameFilter) -> impl Iterator<Item = CatalogStep<T>> + '_ {
    filter
        .iter()
        .flatten()
        .filter_map(|name| behavior_step(name))
}

impl TestCatalog {
    fn read<T: Send + 'static>(
        session: &Session<TestConnector>,
        steps: impl IntoIterator<Item = CatalogStep<T>>,
    ) -> ExecutionOutput<T> {
        let probe = session.access();
        let stop = Arc::new(Stop::default());
        let stream = CatalogStream {
            steps: steps.into_iter().collect(),
            started: false,
            probe: Arc::clone(probe),
            stop: Arc::clone(&stop),
        };
        let cancel = TestCancel {
            probe: Arc::clone(probe),
            stop,
        };
        ExecutionOutput::new(Box::pin(stream), Arc::new(cancel))
    }
}

const PUBLIC: [&str; 2] = ["test", "public"];
const SALES: [&str; 2] = ["test", "sales"];
const RESTRICTED: [&str; 2] = ["test", "restricted"];

impl Catalog<TestConnector> for TestCatalog {
    type Table = TestTable;
    type Context = ();

    fn open_context(_session: &Arc<Probe>) -> Result<(), ConnectorError> {
        Ok(())
    }

    fn derive_table_metadata(table: &TestTable, _settings: &()) -> TableMetadata {
        table.to_table_metadata()
    }

    fn namespace_list(
        session: &Session<TestConnector>,
        filter: &NameFilter,
    ) -> Result<ExecutionOutput<Listed<NamespacePath>>, ConnectorError> {
        let mut steps: Vec<_> = [PUBLIC, SALES]
            .into_iter()
            .filter(|namespace| matches(filter, namespace[1]))
            .map(|namespace| {
                CatalogStep::Item(Listed::Item(NamespacePath {
                    names: names(&namespace),
                }))
            })
            .collect();
        if matches(filter, RESTRICTED[1]) {
            steps.push(CatalogStep::Item(Listed::Unreadable {
                scope: NamespacePath {
                    names: names(&RESTRICTED),
                },
                reason: "permission denied for the namespace".to_owned(),
            }));
        }
        steps.extend(filter_steps(filter));
        Ok(Self::read(session, steps))
    }

    fn table_list(
        session: &Session<TestConnector>,
        namespaces: &NameFilter,
        tables: &NameFilter,
    ) -> Result<ExecutionOutput<Listed<TableEntry>>, ConnectorError> {
        let fixture = [
            (PUBLIC, "orders", TableKind::Table),
            (PUBLIC, "order_view", TableKind::View),
            (
                SALES,
                "events",
                TableKind::Other("partitioned table".to_owned()),
            ),
        ];
        let mut steps: Vec<_> = fixture
            .into_iter()
            .filter(|(namespace, name, _)| {
                matches(namespaces, namespace[1]) && matches(tables, name)
            })
            .map(|(namespace, name, kind)| {
                let mut path = names(&namespace);
                path.push(name.to_owned());
                CatalogStep::Item(Listed::Item(TableEntry {
                    table: TableReference::new(path).expect("fixture names are non-empty"),
                    kind,
                }))
            })
            .collect();
        if matches(namespaces, RESTRICTED[1]) {
            steps.push(CatalogStep::Item(Listed::Unreadable {
                scope: NamespacePath {
                    names: names(&RESTRICTED),
                },
                reason: "permission denied for the namespace".to_owned(),
            }));
        }
        steps.extend(filter_steps(namespaces));
        steps.extend(filter_steps(tables));
        Ok(Self::read(session, steps))
    }

    fn table_metadata(
        session: &Session<TestConnector>,
        tables: &[TableReference],
    ) -> Result<ExecutionOutput<TableRecord<TestTable>>, ConnectorError> {
        let steps: Vec<_> = tables
            .iter()
            .map(|table| {
                let name = table.names().last().map_or("", String::as_str);
                let read = |fixture| TableRecord::Read {
                    metadata: TestTable {
                        table: table.names().to_vec(),
                        fixture,
                        note: None,
                    },
                    read_at: UNIX_EPOCH + Duration::from_secs(1_700_000_000),
                };
                behavior_step(name).unwrap_or_else(|| {
                    CatalogStep::Item(match name {
                        "orders" => read(TestFixture::Orders),
                        "orders_renamed" => read(TestFixture::OrdersRenamed),
                        "orders_recreated" => read(TestFixture::OrdersRecreated),
                        "orders_partial" => read(TestFixture::OrdersPartial),
                        "order_view" => read(TestFixture::OrderView),
                        "events" => read(TestFixture::Events),
                        "reads" => read(TestFixture::Reads),
                        "values" | "remote_values" => read(TestFixture::Values),
                        "secret" => TableRecord::PermissionDenied {
                            table: table.clone(),
                            reason: "permission denied for the table".to_owned(),
                        },
                        "hidden" => TableRecord::NotFound {
                            table: table.clone(),
                            reason: "the catalog may hide the table".to_owned(),
                        },
                        _ => TableRecord::DoesNotExist {
                            table: table.clone(),
                        },
                    })
                })
            })
            .collect();
        Ok(Self::read(session, steps))
    }
}

/// A catalog read's items, produced one per pull.
struct CatalogStream<T> {
    steps: VecDeque<CatalogStep<T>>,
    started: bool,
    probe: Arc<Probe>,
    stop: Arc<Stop>,
}

impl<T> Unpin for CatalogStream<T> {}

impl<T> Stream for CatalogStream<T> {
    type Item = Result<T, ConnectorError>;

    fn poll_next(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if !this.started {
            this.started = true;
            this.probe.sent.fetch_add(1, Ordering::SeqCst);
        }
        Poll::Ready(this.steps.pop_front().map(|step| match step {
            CatalogStep::Item(item) => Ok(item),
            CatalogStep::Block => Err(this.stop.wait()),
            CatalogStep::Fail => Err(source_failure()),
            CatalogStep::Panic => panic!("the test connector panicked in a catalog read"),
        }))
    }
}

impl<T> Drop for CatalogStream<T> {
    fn drop(&mut self) {
        self.probe.released.fetch_add(1, Ordering::SeqCst);
    }
}
