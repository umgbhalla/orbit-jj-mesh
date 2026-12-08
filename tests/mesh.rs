//! Tests covering mesh membership: pairing machines, gossiping peers and repos.

mod harness;

use std::fs;

use harness::{TestMesh, add_and_clone, connect, descriptions, roster, wait_converged};
use jj_mesh::daemon::control::{ConnectionStatus, Request, Response, WorkspacePlace};
use serde_json::json;

/// Machines that never paired directly learn about each other through
/// gossip: they connect on their own, repos added anywhere become
/// clonable everywhere, and removing a repo retires it mesh-wide.
#[tokio::test]
async fn membership_gossips_transitively() {
    // Only A-B and B-C are paired.
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let c = mesh.machine("machine-c").await;
    connect(&b, &c).await;

    // A and C discover each other through B and connect directly.
    c.wait_peer_connected("machine-a").await;
    a.wait_peer_connected("machine-c").await;

    // C clones a repo added on A and receives its commits.
    let (dir_a, dir_c) = add_and_clone(&mesh, &a, &c, "proj").await;
    mesh.jj.commit_file(&dir_a, "file.txt", "from a");
    wait_converged(&dir_a, &dir_c).await;
    assert!(descriptions(&mesh, &dir_c).contains("from a"));

    // Removing the repo on A gossips a tombstone that unregisters it
    // everywhere, including on C where it is registered.
    assert!(a.remove_repo("proj").await);
    assert!(a.status().await.repos.is_empty());
    c.wait("proj removed", |s| {
        s.repos.is_empty() && s.available.is_empty()
    })
    .await;
}

/// Scripts identify a machine and its peers from the CLI alone: `peer id`
/// prints the id the peers list the machine under, and `status --json`
/// carries the same ids with the names, the connections and the daemon
/// build.
#[tokio::test]
async fn cli_identifies_the_machine_and_its_peers() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let id_a = mesh.cli(&a, &["peer", "id"]).await;
    let id_b = mesh.cli(&b, &["peer", "id"]).await;
    assert_eq!(id_a.trim(), a.status().await.endpoint.to_string());

    let out = mesh.cli(&a, &["status", "--json"]).await;
    let status: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(status["name"], "machine-a");
    assert_eq!(status["endpoint"], id_a.trim());
    assert_eq!(status["version"], env!("CARGO_PKG_VERSION"));
    // The CLI and the in-process daemon are one build.
    let version = mesh.cli(&a, &["--version"]).await;
    let build = status["build"].as_str().unwrap();
    assert!(version.trim().ends_with(&format!("({build})")), "{version}");

    let peers = status["peers"].as_array().unwrap();
    assert_eq!(peers.len(), 1, "{out}");
    assert_eq!(peers[0]["name"], "machine-b");
    assert_eq!(peers[0]["endpoint"], id_b.trim());
    assert!(peers[0]["connection"]["Connected"].is_object(), "{out}");

    // `peer list` shows the same peers, as a table or as JSON.
    let list = mesh.cli(&a, &["peer", "list", "--json"]).await;
    let list: serde_json::Value = serde_json::from_str(&list).unwrap();
    assert_eq!(list, status["peers"]);
    let table = mesh.cli(&a, &["peer", "list"]).await;
    assert!(table.contains("machine-b") && table.contains(id_b.trim()));
}

/// Forgetting a repo locally unregisters it on that machine only, as long
/// as another machine holds it: the mesh keeps the repo, it can be cloned again right away (the daemon
/// keeps the peers' announcements), and sync resumes in both directions
/// afterwards (announcement sequences survive the re-registration).
#[tokio::test]
async fn forgetting_locally_keeps_the_repo_clonable() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;

    // Sync some traffic first, so B's announcement sequence has advanced
    // by the time it forgets the repo.
    mesh.jj.commit_file(&dir_b, "file.txt", "before forget");
    wait_converged(&dir_a, &dir_b).await;

    let forgotten = b
        .request(&Request::ForgetRepo {
            name: "proj".to_owned(),
        })
        .await;
    assert!(
        matches!(forgotten, Response::RepoForgotten { .. }),
        "{forgotten:?}",
    );

    // B no longer syncs the repo (and forgetting again is an error)...
    b.wait("proj forgotten locally", |s| {
        s.repos.is_empty()
            && s.available
                .iter()
                .map(|repo| repo.name.as_str())
                .eq(["proj"])
    })
    .await;
    assert_eq!(a.status().await.repos.len(), 1);
    let again = b
        .try_request(&Request::ForgetRepo {
            name: "proj".to_owned(),
        })
        .await;
    assert!(again.is_err(), "{again:?}");
    // A, the last machine holding the repo once B's claims are gone,
    // cannot forget it.
    a.wait("machine-b claims released", |s| {
        s.repos.iter().all(|repo| {
            repo.workspaces
                .iter()
                .all(|ws| !matches!(ws.place, WorkspacePlace::Peer { .. }))
        })
    })
    .await;
    let last = a
        .try_request(&Request::ForgetRepo {
            name: "proj".to_owned(),
        })
        .await;
    let err = last.unwrap_err();
    assert!(
        format!("{err}").contains("no other machine holds"),
        "{err:#}"
    );
    let hint = jj_mesh::hint::of(&err);
    assert!(
        hint.is_some_and(|hint| hint.contains("repo remove")),
        "{hint:?}"
    );

    // ...but the repo clones again into a fresh directory and catches up...
    let dir_b2 = mesh.jj.init_pull_target("proj-again", "machine-b-again");
    b.clone_repo("proj", &dir_b2).await;
    wait_converged(&dir_a, &dir_b2).await;
    assert!(descriptions(&mesh, &dir_b2).contains("before forget"));

    // ...and changes flow in both directions afterwards.
    mesh.jj.commit_file(&dir_b2, "after.txt", "after forget");
    wait_converged(&dir_a, &dir_b2).await;
    assert!(descriptions(&mesh, &dir_a).contains("after forget"));
}

/// Pairing requires the ticket secret, and a failed attempt never
/// persists a peer nor burns the host's ticket.
#[tokio::test]
async fn pairing_requires_the_ticket_secret() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;

    let ticket = a.host_pairing().await;

    // A join with a tampered secret is rejected; nobody is paired.
    let rejected = b.try_join_pairing(tamper_secret(&ticket)).await;
    assert!(rejected.is_err(), "{rejected:?}");
    assert!(a.status().await.peers.is_empty());
    assert!(b.status().await.peers.is_empty());

    // The ticket survives the bad attempt: the original one works.
    b.join_pairing(ticket).await;
    a.wait_peer_connected("machine-b").await;
    b.wait_peer_connected("machine-a").await;
}

/// A pairing ticket stops working once its pairing has concluded.
#[tokio::test]
async fn pairing_ticket_is_single_use() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;
    let c = mesh.machine("machine-c").await;

    let ticket = a.host_pairing().await;

    // B pairs with the ticket, which redeems it.
    b.join_pairing(ticket.clone()).await;
    a.wait_peer_connected("machine-b").await;

    // Reusing the ticket is refused; the third machine is not paired.
    let reused = c.try_join_pairing(ticket).await;
    assert!(reused.is_err(), "{reused:?}");
    assert!(c.status().await.peers.is_empty());
    assert_eq!(a.status().await.peers.len(), 1);
}

/// A failed attempt by the ticket holder (here: announcing an unacceptable
/// name) does not burn the ticket: fixing the problem and retrying with
/// the same ticket works.
#[tokio::test]
async fn failed_attempt_keeps_the_ticket_valid() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let mut b = mesh.machine("machine-b").await;

    // B carries a name the host refuses (a control character); only a
    // hand-edited state can hold one.
    b.stop().await;
    b.edit_state(|state| state.machine.name = "machine\u{7}b".to_owned());
    b.start().await;

    let ticket = a.host_pairing().await;

    let rejected = b.try_join_pairing(ticket.clone()).await;
    assert!(rejected.is_err(), "{rejected:?}");
    assert!(a.status().await.peers.is_empty());

    b.rename("machine-b").await;
    b.join_pairing(ticket).await;
    a.wait_peer_connected("machine-b").await;
}

/// A renamed machine keeps its connections, and its peers learn the new
/// name through the gossip; the name survives a restart.
#[tokio::test]
async fn rename_reaches_the_peers() {
    let mesh = TestMesh::new();
    let (mut a, b) = mesh.connected_pair().await;

    a.rename("desk").await;
    assert_eq!(a.status().await.name, "desk");
    b.wait_peer_connected("desk").await;

    a.stop().await;
    a.start().await;
    assert_eq!(a.status().await.name, "desk");
}

/// A daemon upgraded over a format 1 state, which keyed repos by name,
/// migrates it and keeps syncing.
#[tokio::test]
async fn legacy_state_upgrades_seamlessly() {
    let mesh = TestMesh::new();
    let (mut a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;
    let repo = a.status().await.repos.remove(0);

    a.stop().await;
    let file = a.config_dir().mesh_file();
    let read =
        || -> serde_json::Value { serde_json::from_slice(&fs::read(&file).unwrap()).unwrap() };
    let mut state = read();
    let state = state.as_object_mut().unwrap();
    state.remove("format");
    state.insert(
        "repos".to_owned(),
        json!({ "proj": { "id": repo.id, "path": repo.path } }),
    );
    state.insert(
        "mesh_repos".to_owned(),
        json!({ "proj": { "version": 1, "status": { "present": { "id": repo.id } } } }),
    );
    fs::write(&file, serde_json::to_vec(state).unwrap()).unwrap();

    a.start().await;
    assert_eq!(a.status().await.repos[0].id, repo.id);
    assert_eq!(read()["format"], 2);

    a.wait_peer_connected(&b.name).await;
    mesh.jj.commit_file(&dir_a, "a.txt", "after upgrade");
    wait_converged(&dir_a, &dir_b).await;
    assert!(descriptions(&mesh, &dir_b).contains("after upgrade"));
}

/// A repo renamed on one machine keeps syncing under its new name on the
/// machines holding it.
#[tokio::test]
async fn renamed_repo_keeps_syncing() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;

    a.rename_repo("proj", "renamed").await;
    b.wait("proj renamed", |s| {
        s.repos
            .iter()
            .map(|repo| repo.name.as_str())
            .eq(["renamed"])
    })
    .await;

    mesh.jj.commit_file(&dir_a, "a.txt", "after rename");
    wait_converged(&dir_a, &dir_b).await;
    assert!(descriptions(&mesh, &dir_b).contains("after rename"));
}

/// Repos added under one name by machines not connected yet are kept
/// apart: the name shows as a conflict and selects the repo held here.
#[tokio::test]
async fn repos_sharing_a_name_stay_apart() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;
    let dir_a = mesh.jj.init_repo("proj-a");
    a.add_repo("proj", &dir_a).await;
    b.add_repo("proj", &mesh.jj.init_repo("proj-b")).await;
    connect(&a, &b).await;

    for machine in [&a, &b] {
        machine
            .wait("name conflict", |s| {
                s.conflicts
                    .iter()
                    .any(|c| c.name == "proj" && c.repos.len() == 2)
                    && s.repos.len() == 1
                    && s.available.len() == 1
            })
            .await;
    }
}

/// Hosting again replaces the outstanding ticket: only the newest one is
/// valid.
#[tokio::test]
async fn rehosting_replaces_the_ticket() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;

    let stale = a.host_pairing().await;
    let fresh = a.host_pairing().await;

    // The replaced ticket is dead, and rejecting it does not burn the
    // fresh one...
    let rejected = b.try_join_pairing(stale).await;
    assert!(rejected.is_err(), "{rejected:?}");
    assert!(a.status().await.peers.is_empty());

    // ...while the fresh one pairs.
    b.join_pairing(fresh).await;
    a.wait_peer_connected("machine-b").await;
}

/// A machine with a roster only adopts the gossiped peers it lists. The
/// roster is read on every membership, so rewriting it needs no restart,
/// and one that cannot be parsed admits nobody.
#[tokio::test]
async fn roster_gates_gossiped_peers() {
    let mesh = TestMesh::new();
    let (a, b) = mesh.connected_pair().await;
    let c = mesh.machine("machine-c").await;
    let (id_a, id_b) = (a.endpoint().await, b.endpoint().await);
    // B renames itself to mark a membership: once C shows the new name,
    // it merged everything B gossiped along, A's record included.
    let gossip = async |name: &str| {
        b.rename(name).await;
        c.wait(&format!("{name} gossiped"), |s| {
            s.peers.iter().any(|peer| peer.name == name)
        })
        .await;
    };
    let peers_of_c = async || {
        let status = c.status().await;
        let peers = status.peers.into_iter().map(|peer| peer.endpoint);
        peers.collect::<Vec<_>>()
    };

    // C's roster is damaged. Pairing with a ticket still works, but the
    // peer it learns from B is not adopted: A, which has no roster and
    // adopted C, is refused when it dials.
    c.write_roster("{ not json");
    connect(&b, &c).await;
    gossip("machine-b-1").await;
    assert_eq!(peers_of_c().await, [id_b]);
    a.wait("machine-c refusing the connection", |s| {
        s.peers.iter().any(|peer| {
            peer.name == "machine-c" && matches!(peer.connection, ConnectionStatus::Backoff { .. })
        })
    })
    .await;

    // A valid roster that does not list A refuses it as well...
    c.write_roster(&roster(&[id_b]));
    gossip("machine-b-2").await;
    assert_eq!(peers_of_c().await, [id_b]);

    // ...and listing A admits it on the next membership: both connect.
    c.write_roster(&roster(&[id_a, id_b]));
    gossip("machine-b-3").await;
    c.wait_peer_connected("machine-a").await;
    a.wait_peer_connected("machine-c").await;

    // Dropping A from the roster does not evict it: removing a peer is
    // an explicit action, which still reaches every machine.
    c.write_roster(&roster(&[id_b]));
    gossip("machine-b-4").await;
    assert_eq!(c.status().await.peers.len(), 2);
    let removed = b
        .request(&Request::RemovePeer {
            peer: "machine-a".to_owned(),
        })
        .await;
    assert!(matches!(removed, Response::PeerRemoved(_)), "{removed:?}");
    c.wait("machine-a removed", |s| s.peers.len() == 1).await;
}

/// Machines that add each other by endpoint id connect and sync without
/// a pairing exchange, and without a restart. An add on one side alone
/// connects nothing: the other machine refuses the connection.
#[tokio::test]
async fn adding_by_id_on_both_sides_connects() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;
    let (id_a, id_b) = (a.endpoint().await, b.endpoint().await);

    // A machine cannot add itself, and names are validated.
    assert!(a.try_add_peer_by_id(id_a, None).await.is_err());
    let invalid = a.try_add_peer_by_id(id_b, Some("a\u{200B}b")).await;
    assert!(invalid.is_err(), "{invalid:?}");
    assert!(a.status().await.peers.is_empty());

    // A holds B, under a placeholder name, and dials it; B, which does
    // not hold A, refuses and learns nothing.
    let placeholder = a.add_peer_by_id(id_b, None).await;
    assert_eq!(placeholder, id_b.fmt_short().to_string());
    a.wait("machine-b refusing the connection", |s| {
        s.peers.iter().any(|peer| {
            peer.endpoint == id_b && matches!(peer.connection, ConnectionStatus::Backoff { .. })
        })
    })
    .await;
    assert!(b.status().await.peers.is_empty());

    // Once B adds A as well they connect, and each learns the name the
    // other announces, whatever it was added under.
    let id = id_a.to_string();
    let out = mesh
        .cli(&b, &["peer", "add", "--id", &id, "--name", "desk"])
        .await;
    assert!(out.contains("Added peer desk"), "{out}");
    a.wait_peer_connected("machine-b").await;
    b.wait_peer_connected("machine-a").await;

    // The CLI does not announce a peer it already held as added, with or
    // without a name.
    for args in [
        &["peer", "add", "--id", &id][..],
        &["peer", "add", "--id", &id, "--name", "desk"],
    ] {
        let out = mesh.cli(&b, args).await;
        assert!(out.contains("Already a peer, as machine-a"), "{out}");
        assert!(!out.contains("Added"), "{out}");
    }

    // Adding a peer already held changes nothing.
    assert_eq!(a.add_peer_by_id(id_b, Some("other")).await, "machine-b");
    assert_eq!(a.status().await.peers.len(), 1);

    // Repos sync as between paired machines.
    let (dir_a, dir_b) = add_and_clone(&mesh, &a, &b, "proj").await;
    mesh.jj.commit_file(&dir_a, "file.txt", "from a");
    wait_converged(&dir_a, &dir_b).await;
    assert!(descriptions(&mesh, &dir_b).contains("from a"));
}

/// With a roster, a machine can only be added by id when it is listed.
#[tokio::test]
async fn roster_gates_adding_by_id() {
    let mesh = TestMesh::new();
    let a = mesh.machine("machine-a").await;
    let b = mesh.machine("machine-b").await;
    let (id_a, id_b) = (a.endpoint().await, b.endpoint().await);

    a.write_roster(&roster(&[]));
    let err = a.try_add_peer_by_id(id_b, None).await.unwrap_err();
    assert!(
        format!("{err}").contains("not listed in the roster"),
        "{err:#}"
    );
    let hint = jj_mesh::hint::of(&err);
    assert!(
        hint.is_some_and(|hint| hint.contains("roster.json")),
        "{hint:?}"
    );
    assert!(a.status().await.peers.is_empty());

    // The roster is read on every request: listing B is enough.
    a.write_roster(&roster(&[id_b]));
    a.add_peer_by_id(id_b, None).await;
    b.add_peer_by_id(id_a, None).await;
    a.wait_peer_connected("machine-b").await;
    b.wait_peer_connected("machine-a").await;
}

/// Flips a bit in the ticket's trailing bytes, which hold the secret (the
/// last field of the encoded ticket), keeping the host address intact.
fn tamper_secret(ticket: &str) -> String {
    let encoded = ticket.strip_prefix("jjmesh-pair-").unwrap();
    let mut bytes = data_encoding::BASE32_NOPAD
        .decode(encoded.to_ascii_uppercase().as_bytes())
        .unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let encoded = data_encoding::BASE32_NOPAD
        .encode(&bytes)
        .to_ascii_lowercase();
    format!("jjmesh-pair-{encoded}")
}
