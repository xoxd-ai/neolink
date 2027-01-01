use std::sync::{Arc, Weak};
use tokio::{
    sync::watch::{Receiver as WatchReceiver, Sender as WatchSender},
    time::{interval, sleep, timeout, Duration, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{config::CameraConfig, utils::connect_and_login, AnyResult};
use neolink_core::bc_protocol::BcCamera;

#[derive(Eq, PartialEq, Copy, Clone)]
pub(crate) enum NeoCamThreadState {
    Connected,
    Disconnected,
}

pub(crate) struct NeoCamThread {
    state: WatchReceiver<NeoCamThreadState>,
    config: WatchReceiver<CameraConfig>,
    cancel: CancellationToken,
    camera_watch: WatchSender<Weak<BcCamera>>,
}

impl NeoCamThread {
    pub(crate) async fn new(
        watch_state_rx: WatchReceiver<NeoCamThreadState>,
        watch_config_rx: WatchReceiver<CameraConfig>,
        camera_watch_tx: WatchSender<Weak<BcCamera>>,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            state: watch_state_rx,
            config: watch_config_rx,
            cancel,
            camera_watch: camera_watch_tx,
        }
    }
    async fn run_camera(&mut self, config: &CameraConfig, rtsp_only: bool) -> AnyResult<()> {
        log::trace!("Attempting connection with config: {config:?}");
        let camera = Arc::new(connect_and_login(config).await?);
        log::trace!("  - Connected");

        let cancel_check = self.cancel.clone();
        // Now we wait for a disconnect
        tokio::select! {
            _ = cancel_check.cancelled() => {
                AnyResult::Ok(())
            }
            v = camera.join() => {
                v?;
                Ok(())
            },
            v = async {
                prepare_camera(&camera, config, rtsp_only, &self.camera_watch).await;
                let mut interval = interval(Duration::from_secs(5));
                let mut missed_pings = 0;
                loop {
                    interval.tick().await;
                    log::trace!("Sending ping");
                    match timeout(Duration::from_secs(5), camera.get_linktype()).await {
                        Ok(Ok(_)) => {
                            log::trace!("Ping reply");
                            missed_pings = 0;
                            continue
                        },
                        Ok(Err(neolink_core::Error::UnintelligibleReply { reply, why })) => {
                            // Camera does not support pings just wait forever
                            log::trace!("Pings not supported: {reply:?}: {why}");
                            futures::future::pending().await
                        },
                        Ok(Err(e)) => {
                            break Err(e.into());
                        },
                        Err(_) => {
                            // Timeout
                            if missed_pings < 5 {
                                missed_pings += 1;
                                continue;
                            } else {
                                log::error!("Timed out waiting for camera ping reply");
                                break Err(anyhow::anyhow!("Timed out waiting for camera ping reply"));
                            }
                        }
                    }
                }
            } => v,
        }?;

        let _ = camera.logout().await;
        let _ = camera.shutdown().await;

        Ok(())
    }

    // Will run and attempt to maintain the connection
    //
    // A watch sender is used to send the new camera
    // whenever it changes
    pub(crate) async fn run(&mut self, rtsp_only: bool) -> AnyResult<()> {
        const MAX_BACKOFF: Duration = Duration::from_secs(5);
        const MIN_BACKOFF: Duration = Duration::from_millis(50);

        let mut backoff = MIN_BACKOFF;

        loop {
            self.state
                .clone()
                .wait_for(|state| matches!(state, NeoCamThreadState::Connected))
                .await?;
            let mut config_rec = self.config.clone();

            let config = config_rec.borrow_and_update().clone();
            let now = Instant::now();
            let name = config.name.clone();

            let mut state = self.state.clone();

            let res = tokio::select! {
                Ok(_) = config_rec.changed() => {
                    None
                }
                Ok(_) = state.wait_for(|state| matches!(state, NeoCamThreadState::Disconnected)) => {
                    log::trace!("State changed to disconnect");
                    None
                }
                v = self.run_camera(&config, rtsp_only) => {
                    Some(v)
                }
            };
            self.camera_watch.send_replace(Weak::new());

            if res.is_none() {
                // If None go back and reload NOW
                //
                // This occurs if there was a config change
                log::trace!("Config change or Manual disconnect");
                continue;
            }

            // Else we see what the result actually was
            let result = res.unwrap();

            if now.elapsed() > Duration::from_secs(60) {
                // Command ran long enough to be considered a success
                backoff = MIN_BACKOFF;
            }
            if backoff > MAX_BACKOFF {
                backoff = MAX_BACKOFF;
            }

            match result {
                Ok(()) => {
                    // Normal shutdown
                    log::trace!("Normal camera shutdown");
                    self.cancel.cancel();
                    return Ok(());
                }
                Err(e) => {
                    // An error
                    // Check if it is non-retry
                    let e_inner = e.downcast_ref::<neolink_core::Error>();
                    match e_inner {
                        Some(neolink_core::Error::CameraLoginFail) => {
                            // Fatal
                            log::error!("{name}: Login credentials were not accepted");
                            self.cancel.cancel();
                            return Err(e);
                        }
                        _ => {
                            // Non fatal
                            log::warn!("{name}: Connection Lost: {:?}", e);
                            log::info!("{name}: Attempt reconnect in {:?}", backoff);
                            sleep(backoff).await;
                            backoff *= 2;
                        }
                    }
                }
            }
        }
    }
}

impl Drop for NeoCamThread {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// A receiver waiting for video can request stream info as soon as login
/// and ability discovery finish. Keep the warmup for clock and ping calls.
/// The caller races this future against disconnect and config changes.
async fn prepare_camera(
    camera: &Arc<BcCamera>,
    config: &CameraConfig,
    rtsp_only: bool,
    watch: &WatchSender<Weak<BcCamera>>,
) {
    let early = rtsp_only && !config.show_rtsp_splash() && !config.update_time;
    if early {
        watch.send_replace(Arc::downgrade(camera));
    }
    let warmup = Duration::from_secs(2);
    sleep(warmup).await;
    let check = update_camera_time(camera, &config.name, config.update_time);
    let result = if early {
        // A sleeping clock service must not block connection health checks.
        timeout(warmup, check)
            .await
            .map_err(anyhow::Error::from)
            .and_then(|r| r)
    } else {
        check.await
    };
    if let Err(e) = result {
        log::warn!("{}: Could not check camera time: {e}", config.name);
    }
    sleep(warmup).await;
    if !early {
        watch.send_replace(Arc::downgrade(camera));
    }
}

async fn update_camera_time(camera: &BcCamera, name: &str, update_time: bool) -> AnyResult<()> {
    let cam_time = camera.get_time().await?;
    let mut update = false;
    if let Some(time) = cam_time {
        log::info!("{}: Camera time is already set: {}", name, time);
        if update_time {
            update = true;
        }
    } else if update_time {
        update = true;
        log::warn!("{}: Camera has no time set, Updating", name);
    } else {
        // update_time = false means no write to the camera, even when its
        // clock is unset.
        log::warn!(
            "{}: Camera has no time set. Leaving it, because update_time is false",
            name
        );
    }
    if update {
        use std::time::SystemTime;
        let new_time = SystemTime::now();

        log::info!("{}: Setting time to {:?}", name, new_time);
        match camera.set_time(new_time.into()).await {
            Ok(_) => {
                let cam_time = camera.get_time().await?;
                if let Some(time) = cam_time {
                    log::info!("{}: Camera time is now set: {}", name, time);
                }
            }
            Err(e) => {
                log::error!(
                    "{}: Camera did not accept new time (is user an admin?): Error: {:?}",
                    name,
                    e
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    //! The camera is an in-memory fake with no network. Its clock replies are
    //! SYNTHETIC, written by hand to the fields of `SystemGeneral`.
    use super::*;
    use neolink_core::bc::{model::*, xml::*};
    use neolink_core::bc_protocol::test_util::FakeCamera;

    /// A camera whose clock reads 1 January of `year`, 00:00 UTC. It answers
    /// message 104 with that clock and message 105 with 200. neolink reads a
    /// year before 2019 as "no time set".
    async fn camera_with_clock_in(year: i32) -> FakeCamera {
        FakeCamera::new(&["general"], move |request| {
            let meta = BcMeta {
                msg_id: request.meta.msg_id,
                channel_id: request.meta.channel_id,
                msg_num: request.meta.msg_num,
                response_code: 200,
                stream_type: 0,
                class: 0x0000,
            };
            match request.meta.msg_id {
                MSG_ID_GET_GENERAL => vec![Bc::new_from_xml(
                    meta,
                    BcXml {
                        system_general: Some(SystemGeneral {
                            version: "1.1".to_string(),
                            time_zone: Some(0),
                            year: Some(year),
                            month: Some(1),
                            day: Some(1),
                            hour: Some(0),
                            minute: Some(0),
                            second: Some(0),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )],
                MSG_ID_SET_GENERAL => vec![Bc {
                    meta,
                    body: BcBody::ModernMsg(ModernMsg::default()),
                }],
                _ => vec![],
            }
        })
        .await
        .expect("fake camera")
    }

    #[tokio::test]
    async fn direct_rtsp_can_start_before_clock_reads_when_no_splash_will_be_shown() {
        use futures::FutureExt;
        let config: crate::config::Config =
            toml::from_str("[[cameras]]\nname='gate'\nusername='admin'\naddress='192.0.2.1:9000'")
                .unwrap();
        for (rtsp, splash, idle, write, early) in [
            (true, false, false, false, true),
            (false, false, false, false, false),
            (true, true, false, false, false),
            (true, false, false, true, false),
            (true, true, true, false, true),
            (false, true, true, false, false),
            (true, true, true, true, false),
        ] {
            let mut cfg = config.cameras[0].clone();
            cfg.use_splash = splash;
            cfg.idle_disconnect = idle;
            cfg.update_time = write;
            let (watch, rx) = tokio::sync::watch::channel(Weak::new());
            let fake = camera_with_clock_in(2026).await;
            let camera = Arc::new(fake.camera);
            // Poll through login publication, then cancel during warmup.
            assert!(prepare_camera(&camera, &cfg, rtsp, &watch)
                .now_or_never()
                .is_none());
            assert_eq!(rx.borrow().upgrade().is_some(), early);
            drop(camera);
            assert!(rx.borrow().upgrade().is_none());
        }
    }

    /// TIN-8227: with `update_time = false`, a camera that reports no time
    /// gets message 104 only. Message 105 would write its clock.
    #[tokio::test]
    async fn update_time_false_never_writes_a_camera_with_no_time() {
        let fake = camera_with_clock_in(1999).await;

        update_camera_time(&fake.camera, "fake", false)
            .await
            .expect("time check");

        assert_eq!(fake.received_ids(), vec![MSG_ID_GET_GENERAL]);
    }

    /// With `update_time = false`, a camera with its time set gets message
    /// 104 only.
    #[tokio::test]
    async fn update_time_false_never_writes_a_camera_with_a_time() {
        let fake = camera_with_clock_in(2026).await;

        update_camera_time(&fake.camera, "fake", false)
            .await
            .expect("time check");

        assert_eq!(fake.received_ids(), vec![MSG_ID_GET_GENERAL]);
    }

    /// Control for the two tests above: the fake does see a clock write when
    /// one is asked for, so an empty write list is not an artefact of the
    /// fake.
    #[tokio::test]
    async fn update_time_true_writes_a_camera_with_no_time() {
        let fake = camera_with_clock_in(1999).await;

        update_camera_time(&fake.camera, "fake", true)
            .await
            .expect("time check");

        assert_eq!(
            fake.received_ids(),
            vec![MSG_ID_GET_GENERAL, MSG_ID_SET_GENERAL, MSG_ID_GET_GENERAL]
        );
    }

    /// The `true` path is unchanged: a camera with its time set still gets
    /// its clock synced with message 105.
    #[tokio::test]
    async fn update_time_true_writes_a_camera_with_a_time() {
        let fake = camera_with_clock_in(2026).await;

        update_camera_time(&fake.camera, "fake", true)
            .await
            .expect("time check");

        assert_eq!(
            fake.received_ids(),
            vec![MSG_ID_GET_GENERAL, MSG_ID_SET_GENERAL, MSG_ID_GET_GENERAL]
        );
    }
}
