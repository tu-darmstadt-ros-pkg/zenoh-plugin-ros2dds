//
// A crashed node that is respawned under the same name must keep its routes.
// The respawned process declares its endpoints before the lease of the crashed one expires, so
// the bridge sees the old endpoints leave while those of the same node name already serve.
//
//   robot bridge (listens) <- operator bridge (connects), one DDS domain each

pub mod common;

use std::time::Duration;

use common::{operator_bridge_cfg, robot_bridge_cfg, DdsProbe, Endpoint};

// longer than the Cyclone DDS participant lease (10 s by default)
const LEASE_WAIT: Duration = Duration::from_secs(20);
const WAIT: Duration = Duration::from_secs(20);
const SETTLE: Duration = Duration::from_secs(3);

/// Waits until the crashed process's endpoint is gone from DDS and only its successor's remains.
async fn wait_for_lease_expiry(count: impl Fn() -> usize) {
    assert!(
        common::eventually(WAIT, || count() == 2).await,
        "the respawned endpoint never appeared next to the crashed one: {}",
        count()
    );
    assert!(
        common::eventually(LEASE_WAIT, || count() == 1).await,
        "the crashed endpoint never left DDS: {}",
        count()
    );
    tokio::time::sleep(SETTLE).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn service_survives_a_crashed_and_respawned_server() {
    common::init_env();
    let (rd, od, port) = (70, 71, 7904);
    let robot = common::create_bridge_with(&robot_bridge_cfg(rd, port)).await;
    let operator = common::create_bridge_with(&operator_bridge_cfg(od, port)).await;
    let probe = DdsProbe::new(rd);
    let args = ["server", "/respawn_add", "rel", "vol", "10"];

    let crashed = Endpoint::spawn_named("crashed", rd, "respawning_server", &args).await;
    assert_eq!(
        common::call_service(od, "/respawn_add").await,
        "CALLER_GOT_RESPONSE sum=42"
    );

    crashed.kill().await;
    let respawned = Endpoint::spawn_named("respawned", rd, "respawning_server", &args).await;
    wait_for_lease_expiry(|| probe.readers("rq/respawn_addRequest")).await;
    assert_eq!(
        common::call_service(od, "/respawn_add").await,
        "CALLER_GOT_RESPONSE sum=42",
        "the service route left with the crashed server"
    );

    respawned.stop().await;
    common::close_bridge(operator).await;
    common::close_bridge(robot).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn topic_survives_a_crashed_and_respawned_publisher() {
    common::init_env();
    let (rd, od, port) = (72, 73, 7905);
    let robot = common::create_bridge_with(&robot_bridge_cfg(rd, port)).await;
    let operator = common::create_bridge_with(&operator_bridge_cfg(od, port)).await;
    let probe = DdsProbe::new(rd);
    let args = |tag| ["pub", "/respawn_chatter", "rel", "vol", "10", tag];

    let sub = Endpoint::spawn("sub", od, &["sub", "/respawn_chatter", "rel", "vol", "10"]).await;
    let crashed = Endpoint::spawn_named("crashed", rd, "respawning_pub", &args("old")).await;
    assert!(
        common::eventually(WAIT, || sub.live_from("old") > 0).await,
        "no data from the first publisher: {}",
        sub.raw_result()
    );

    crashed.kill().await;
    let respawned = Endpoint::spawn_named("respawned", rd, "respawning_pub", &args("new")).await;
    wait_for_lease_expiry(|| probe.writers("rt/respawn_chatter")).await;
    let before = sub.live_from("new");
    assert!(
        common::eventually(WAIT, || sub.live_from("new") > before + 10).await,
        "the topic route left with the crashed publisher: {}",
        sub.raw_result()
    );

    respawned.stop().await;
    sub.stop().await;
    common::close_bridge(operator).await;
    common::close_bridge(robot).await;
}
