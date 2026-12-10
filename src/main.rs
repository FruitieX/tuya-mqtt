use crate::config::read_config_devices;
use crate::mqtt::init_mqtt;
use crate::tuya::init_tuya;

mod config;
mod mqtt;
mod tuya;
mod tuyapi;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    let (mqtt_config, tuya_config) = read_config_devices()?;
    let mqtt_client = init_mqtt(&mqtt_config, &tuya_config).await?;

    for device in tuya_config.devices.into_values() {
        let mqtt_client = mqtt_client.clone();
        init_tuya(device, mqtt_client).await;
    }

    // As PID 1 in a container, SIGTERM has no default action, so handle it too.
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = tokio::signal::ctrl_c() => r?,
        _ = sigterm.recv() => {}
    }

    Ok(())
}
