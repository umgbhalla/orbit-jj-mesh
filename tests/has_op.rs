//! Tests covering the operation presence query (`jj-mesh repo has-op`).

mod harness;

use std::path::Path;

use harness::{TestMesh, add_and_clone, wait_converged};

/// The id of the root operation, which every repo has.
const ROOT_OP: &str = "00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000";

/// The current operation of the repo at `dir`, as its full hex id.
fn head_op(mesh: &TestMesh, dir: &Path) -> String {
    mesh.jj
        .jj_output(dir, &["op", "log", "--no-graph", "-n", "1", "-T", "id"])
}

/// A well-formed operation id no repo stores.
fn absent_op() -> String {
    "f".repeat(ROOT_OP.len())
}

/// A stored operation is found, an absent one is not, and neither a repo
/// that is not registered here nor a malformed id gets an answer.
#[tokio::test]
async fn tells_stored_operations_from_absent_ones() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let dir = mesh.jj.init_repo("proj");
    a.add_repo("proj", &dir).await;
    b.wait_available("proj").await;
    let first = head_op(&mesh, &dir);
    assert_eq!(first.len(), ROOT_OP.len());

    assert!(a.has_op("proj", &first).await.unwrap());
    assert!(a.has_op("proj", ROOT_OP).await.unwrap());
    assert!(!a.has_op("proj", &absent_op()).await.unwrap());
    // The hex digits are read in either case.
    assert!(a.has_op("proj", &first.to_uppercase()).await.unwrap());
    // The repo is also selected by its id.
    let id = a.status().await.repos[0].id.to_string();
    assert!(a.has_op(&id, &first).await.unwrap());

    // An operation made after the daemon opened the repo is found, and it
    // does not have to be an op head.
    mesh.jj.commit_file(&dir, "file.txt", "later");
    let later = head_op(&mesh, &dir);
    assert_ne!(later, first);
    assert!(a.has_op("proj", &later).await.unwrap());
    assert!(a.has_op("proj", &first).await.unwrap());

    let unknown = a.has_op("nope", &first).await.unwrap_err();
    assert!(
        unknown.to_string().contains("no repo named nope"),
        "{unknown}"
    );
    // B knows the mesh repo, but holds no copy of it.
    let unregistered = b.has_op("proj", &first).await.unwrap_err();
    assert!(
        unregistered.to_string().contains("not registered"),
        "{unregistered}"
    );

    // Prefixes are refused, even unique ones.
    let prefix = a.has_op("proj", &first[..12]).await.unwrap_err();
    assert!(
        prefix.to_string().contains("not a full operation id"),
        "{prefix}"
    );
    for malformed in ["", "xyz", &first[..11], &format!("{first}00")] {
        assert!(a.has_op("proj", malformed).await.is_err(), "{malformed:?}");
    }
}

/// An operation made on another machine is absent until it is synced,
/// and found as soon as it is.
#[tokio::test]
async fn finds_operations_once_synced() {
    let mesh = TestMesh::new();
    let (mut a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;

    // Made while A is offline, the operation cannot have reached B.
    a.stop().await;
    mesh.jj.commit_file(&dir_a, "a.txt", "from a");
    let op = head_op(&mesh, &dir_a);
    assert!(!b.has_op("proj", &op).await.unwrap());

    a.start().await;
    b.wait_op("proj", &op).await;
    wait_converged(&dir_a, &dir_b).await;
    assert!(b.has_op("proj", &op).await.unwrap());
}

/// A registered repo whose storage is gone gets an error, not an answer
/// about the jj repo containing its directory.
#[tokio::test]
async fn never_answers_for_a_parent_repo() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let outer = mesh.jj.init_repo("outer");
    mesh.jj.jj(&outer, &["git", "init", "inner"]);
    let inner = outer.join("inner");
    a.add_repo("inner", &inner).await;
    let outer_op = head_op(&mesh, &outer);
    let inner_op = head_op(&mesh, &inner);

    assert!(a.has_op("inner", &inner_op).await.unwrap());
    assert!(!a.has_op("inner", &outer_op).await.unwrap());

    std::fs::rename(inner.join(".jj"), outer.join("moved.jj")).unwrap();
    for op in [&outer_op, &inner_op, ROOT_OP] {
        let gone = a.has_op("inner", op).await.unwrap_err();
        assert!(gone.to_string().contains("inner"), "{gone}");
    }
}

/// A server answers for its bare repos.
#[tokio::test]
async fn finds_operations_in_bare_repos() {
    let mesh = TestMesh::new();
    let (a, server) = mesh.connected_pair().await;
    server.set_server(true).await;
    let dir = mesh.jj.init_repo("proj");
    a.add_repo("proj", &dir).await;
    let bare = server.wait_repo("proj").await;
    wait_converged(&dir, &bare).await;

    assert!(server.has_op("proj", &head_op(&mesh, &dir)).await.unwrap());
    assert!(!server.has_op("proj", &absent_op()).await.unwrap());

    mesh.jj.commit_file(&dir, "file.txt", "after the pull");
    server.wait_op("proj", &head_op(&mesh, &dir)).await;
}

/// The command prints the answer and tells it by its exit status.
#[tokio::test]
async fn command_reports_through_its_exit_status() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let dir = mesh.jj.init_repo("proj");
    a.add_repo("proj", &dir).await;
    let op = head_op(&mesh, &dir);

    let stored = mesh.cli_output(&a, &["repo", "has-op", "proj", &op]).await;
    assert_eq!(stored.status.code(), Some(0));
    assert_eq!(stored.stdout, b"true\n");

    let absent = mesh
        .cli_output(&a, &["repo", "has-op", "proj", &absent_op()])
        .await;
    assert_eq!(absent.status.code(), Some(1));
    assert_eq!(absent.stdout, b"false\n");
    assert_eq!(absent.stderr, b"");

    let malformed = mesh
        .cli_output(&a, &["repo", "has-op", "proj", &op[..12]])
        .await;
    assert_eq!(malformed.status.code(), Some(1));
    assert_eq!(malformed.stdout, b"");
    let stderr = String::from_utf8_lossy(&malformed.stderr);
    assert!(stderr.contains("not a full operation id"), "{stderr}");
}
