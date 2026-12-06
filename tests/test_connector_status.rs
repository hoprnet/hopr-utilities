//! The test connector reports the component status a test sets on its faults.
#![cfg(feature = "testing-blokli")]

use hopr_api::{
    node::{ComponentStatus, ComponentStatusReporter},
    types::{
        crypto::prelude::{ChainKeypair, Keypair},
        primitive::prelude::Address,
    },
};
use hopr_utilities::testing::blokli::{BlokliTestStateBuilder, create_test_blokli_connector};

#[tokio::test]
async fn test_connector_should_report_the_status_set_on_its_faults() -> anyhow::Result<()> {
    let keys = ChainKeypair::random();
    let module = Address::from([7u8; 20]);
    let client = BlokliTestStateBuilder::default()
        .with_hopr_network_chain_info("piz-palu-staging")
        .build_dynamic_client(module);
    let connector = create_test_blokli_connector(&keys, client, module).await?;
    let faults = connector.faults();

    assert_eq!(connector.component_status(), ComponentStatus::Ready);

    faults.set_status(ComponentStatus::Degraded("writes stalled".into()));
    assert_eq!(
        connector.component_status(),
        ComponentStatus::Degraded("writes stalled".into())
    );

    faults.reset_status();
    assert_eq!(connector.component_status(), ComponentStatus::Ready);
    Ok(())
}
