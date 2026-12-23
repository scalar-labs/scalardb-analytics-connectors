//! Cancelling the connector's own reads, called directly as another Connector
//! composing them would: the runtime's stream checks its own cancellation
//! before each pull, so these cases are only visible below it.

use std::{
    sync::mpsc,
    task::{Context, Poll, Waker},
    thread,
    time::Duration,
};

use connector_dynamodb::{
    CONNECTOR, DynamoDbAccess, DynamoDbCatalog, DynamoDbConnector, NAMESPACE,
};
use connector_sdk::{
    Access, Catalog, ConnectionOptions, Connector, ConnectorError, ConnectorStream, ErrorKind,
    ExecutionOutput, LibrarySettings, NameFilter, PushdownRequest, PushdownResult, Session,
    conformance::plan::{ReadPlan, binary, text},
};
use serde_json::json;
use tokio::runtime::Runtime;

use super::{MockDynamoDb, metadata::orders, ok, options};

/// The connector's runtime and a session on a Data Source of `mock`, opened
/// without the SDK runtime.
fn open(mock: &MockDynamoDb) -> (Runtime, Session<DynamoDbConnector>) {
    let runtime = DynamoDbAccess::open_library(&LibrarySettings::default()).unwrap();
    let options =
        ConnectionOptions::parse(&DynamoDbConnector::descriptor(), options(&mock.url())).unwrap();
    let data_source = DynamoDbAccess::open_data_source(
        &runtime,
        CONNECTOR,
        options,
        Some(Duration::from_secs(10)),
    )
    .unwrap();
    let session = Session::open(DynamoDbAccess::open_session(&data_source).unwrap(), ()).unwrap();
    (runtime, session)
}

/// Pulls once; the connector's reads never return `Pending`.
fn pull<T>(stream: &mut ConnectorStream<T>) -> Option<Result<T, ConnectorError>> {
    match stream
        .as_mut()
        .poll_next(&mut Context::from_waker(Waker::noop()))
    {
        Poll::Ready(item) => item,
        Poll::Pending => panic!("a pull returned pending"),
    }
}

fn assert_cancelled<T>(pulled: Option<Result<T, ConnectorError>>) {
    match pulled {
        Some(Err(error)) => assert_eq!(error.kind(), ErrorKind::Cancellation, "{error}"),
        Some(Ok(_)) => panic!("the pull returned an item"),
        None => panic!("the read ended"),
    }
}

/// Starts the planned read of both keys of `orders`.
fn read_orders(session: &Session<DynamoDbConnector>) -> ExecutionOutput {
    let offered = ReadPlan::new(
        [NAMESPACE, "orders"],
        vec![("pk", text(false)), ("sk", binary(false))],
    )
    .build();
    let PushdownResult::Planned { pushdown } = DynamoDbConnector::plan(
        session,
        PushdownRequest {
            offered_plan: offered,
        },
    )
    .unwrap() else {
        panic!("not planned");
    };
    DynamoDbConnector::read(session, &pushdown.remote).unwrap()
}

/// A mock with `orders` described, whose first `Scan` page is followed by a
/// second one.
fn two_pages() -> MockDynamoDb {
    let mock = MockDynamoDb::start();
    mock.on(
        "DescribeTable",
        Some(json!({ "TableName": "orders" })),
        ok(orders(2)),
    );
    let after = json!({ "pk": { "S": "a" }, "sk": { "B": "AA==" } });
    mock.on(
        "Scan",
        Some(json!({ "ExclusiveStartKey": after })),
        ok(json!({
            "Items": [{ "pk": { "S": "b" }, "sk": { "B": "AA==" } }],
            "Count": 1,
            "ScannedCount": 1
        })),
    );
    mock.on(
        "Scan",
        None,
        ok(json!({
            "Items": [{ "pk": { "S": "a" }, "sk": { "B": "AA==" } }],
            "Count": 1,
            "ScannedCount": 1,
            "LastEvaluatedKey": after
        })),
    );
    mock
}

/// The operations the mock received, apart from the `ListTables` of opening.
fn operations(mock: &MockDynamoDb) -> Vec<String> {
    // A request sent after a cancel would arrive shortly after it.
    thread::sleep(Duration::from_millis(200));
    mock.requests()
        .into_iter()
        .map(|(operation, _)| operation)
        .filter(|operation| operation != "ListTables")
        .collect()
}

#[test]
fn a_pull_after_a_cancel_returns_no_listed_table() {
    let mock = MockDynamoDb::start();
    mock.on(
        "ListTables",
        Some(json!({})),
        ok(json!({ "TableNames": ["a", "b"] })),
    );
    let (_runtime, session) = open(&mock);
    let (mut tables, cancel) =
        DynamoDbCatalog::table_list(&session, &NameFilter::None, &NameFilter::None)
            .unwrap()
            .into_parts();
    assert!(matches!(pull(&mut tables), Some(Ok(_))));
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut tables));
    assert!(pull(&mut tables).is_none());
}

#[test]
fn a_pull_after_a_cancel_sends_no_next_page() {
    let mock = two_pages();
    let (_runtime, session) = open(&mock);
    let (mut batches, cancel) = read_orders(&session).into_parts();
    assert!(matches!(pull(&mut batches), Some(Ok(_))));
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut batches));
    assert!(pull(&mut batches).is_none());
    // Planning and the schema check describe the table; one page was read.
    assert_eq!(
        operations(&mock),
        ["DescribeTable", "DescribeTable", "Scan"]
    );
}

#[test]
fn a_read_cancelled_before_its_first_pull_sends_nothing() {
    let mock = two_pages();
    let (_runtime, session) = open(&mock);
    let (mut batches, cancel) = read_orders(&session).into_parts();
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut batches));
    // Only planning described the table.
    assert_eq!(operations(&mock), ["DescribeTable"]);
}

#[test]
fn a_cancel_after_the_end_changes_nothing() {
    let mock = two_pages();
    let (_runtime, session) = open(&mock);
    let (mut batches, cancel) = read_orders(&session).into_parts();
    assert!(matches!(pull(&mut batches), Some(Ok(_))));
    assert!(matches!(pull(&mut batches), Some(Ok(_))));
    assert!(pull(&mut batches).is_none());
    cancel.cancel().unwrap();
    cancel.cancel().unwrap();
    assert!(pull(&mut batches).is_none());
    assert_eq!(
        operations(&mock),
        ["DescribeTable", "DescribeTable", "Scan", "Scan"]
    );
}

#[test]
fn a_cancel_stops_a_waiting_pull_promptly() {
    let mock = MockDynamoDb::start();
    mock.on(
        "DescribeTable",
        Some(json!({ "TableName": "orders" })),
        ok(orders(0)),
    );
    mock.on(
        "Scan",
        None,
        ok(json!({ "Items": [], "Count": 0, "ScannedCount": 0 }))
            .set_delay(Duration::from_secs(10)),
    );
    let (_runtime, session) = open(&mock);
    let (mut batches, cancel) = read_orders(&session).into_parts();
    let (sender, pulling) = mpsc::channel();
    // Pulled on another thread, so that a pull that never returns fails the
    // test rather than hanging it.
    thread::spawn(move || {
        let pulled = pull(&mut batches);
        let _ = sender.send((pulled, batches));
    });
    thread::sleep(Duration::from_millis(300));
    cancel.cancel().unwrap();
    // A second cancel while the pull ends changes nothing.
    cancel.cancel().unwrap();
    let (pulled, mut batches) = pulling
        .recv_timeout(Duration::from_secs(5))
        .expect("the pull returns within five seconds of the cancel");
    assert_cancelled(pulled);
    assert!(pull(&mut batches).is_none());
}
