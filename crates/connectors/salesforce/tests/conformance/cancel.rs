//! Cancelling the connector's own reads, called directly as another Connector
//! composing them would: the runtime's stream checks its own cancellation
//! before each pull, so these cases are only visible below it.

use std::{
    sync::mpsc,
    task::{Context, Poll, Waker},
    thread,
    time::Duration,
};

use connector_salesforce::{CONNECTOR, SalesforceAccess, SalesforceCatalog, SalesforceConnector};
use connector_sdk::{
    Access, Catalog, ConnectionOptions, Connector, ConnectorError, ConnectorStream, ErrorKind,
    ExecutionOutput, LibrarySettings, NameFilter, PushdownRequest, PushdownResult, Session,
    conformance::plan::{ReadPlan, text},
};
use tokio::runtime::Runtime;

use super::{NAMESPACE, READER, SalesforceFixture, mock::Mock, objects, users};

/// A mock org, the connector's runtime, and a session on it, opened without
/// the SDK runtime.
fn open() -> (Mock, Runtime, Session<SalesforceConnector>) {
    let fixture = SalesforceFixture {
        mock: Mock::start(objects(), users()),
    };
    let runtime = SalesforceAccess::open_library(&LibrarySettings::default()).unwrap();
    let options =
        ConnectionOptions::parse(&SalesforceConnector::descriptor(), fixture.options(READER))
            .unwrap();
    let data_source = SalesforceAccess::open_data_source(
        &runtime,
        CONNECTOR,
        options,
        Some(Duration::from_secs(10)),
    )
    .unwrap();
    let session = Session::open(SalesforceAccess::open_session(&data_source).unwrap(), ()).unwrap();
    (fixture.mock, runtime, session)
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

/// Starts the planned read of `object`'s `Id`.
fn read(session: &Session<SalesforceConnector>, object: &str) -> ExecutionOutput {
    let offered = ReadPlan::new([NAMESPACE, object], vec![("Id", text(false))]).build();
    let PushdownResult::Planned { pushdown } = SalesforceConnector::plan(
        session,
        PushdownRequest {
            offered_plan: offered,
        },
    )
    .unwrap() else {
        panic!("not planned");
    };
    SalesforceConnector::read(session, &pushdown.remote).unwrap()
}

/// The paths of the requests the mock received after the first `already`.
fn received_after(mock: &Mock, already: usize) -> Vec<String> {
    // A request sent after a cancel would arrive shortly after it.
    thread::sleep(Duration::from_millis(200));
    mock.received().split_off(already)
}

#[test]
fn a_pull_after_a_cancel_returns_no_listed_object() {
    let (_mock, _runtime, session) = open();
    let (mut tables, cancel) =
        SalesforceCatalog::table_list(&session, &NameFilter::None, &NameFilter::None)
            .unwrap()
            .into_parts();
    assert!(matches!(pull(&mut tables), Some(Ok(_))));
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut tables));
    assert!(pull(&mut tables).is_none());
}

#[test]
fn a_pull_after_a_cancel_sends_no_next_page() {
    let (mock, _runtime, session) = open();
    let (mut batches, cancel) = read(&session, "Endless__c").into_parts();
    let planned = mock.received().len();
    assert!(matches!(pull(&mut batches), Some(Ok(_))));
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut batches));
    assert!(pull(&mut batches).is_none());
    let sent = received_after(&mock, planned);
    // The schema check's describe and the first page; no next page.
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert!(
        sent[0].ends_with("/sobjects/Endless__c/describe"),
        "{sent:?}"
    );
    assert!(sent[1].ends_with("/query"), "{sent:?}");
}

#[test]
fn a_read_cancelled_before_its_first_pull_sends_nothing() {
    let (mock, _runtime, session) = open();
    let (mut batches, cancel) = read(&session, "Endless__c").into_parts();
    let planned = mock.received().len();
    cancel.cancel().unwrap();
    assert_cancelled(pull(&mut batches));
    assert_eq!(received_after(&mock, planned), Vec::<String>::new());
}

#[test]
fn a_cancel_after_the_end_changes_nothing() {
    let (mock, _runtime, session) = open();
    let (mut batches, cancel) = read(&session, "Account").into_parts();
    while let Some(batch) = pull(&mut batches) {
        batch.unwrap();
    }
    let read = mock.received().len();
    cancel.cancel().unwrap();
    cancel.cancel().unwrap();
    assert!(pull(&mut batches).is_none());
    assert_eq!(received_after(&mock, read), Vec::<String>::new());
}

#[test]
fn a_cancel_stops_a_waiting_pull_promptly() {
    let (_mock, _runtime, session) = open();
    let (mut batches, cancel) = read(&session, "Slow__c").into_parts();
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
