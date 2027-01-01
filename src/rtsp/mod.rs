///
/// # Neolink RTSP
///
/// This module serves the rtsp streams for the
/// `neolink rtsp` subcommand
///
/// All camera specified in the config.toml will be served
/// over rtsp. By default it bind to all local ip addresses
/// on the port 8554.
///
/// You can view the streams with any rtsp compliement program
/// such as ffmpeg, vlc, blue-iris, home-assistant, zone-minder etc.
///
/// Each camera has it own endpoint based on its name. For example
/// a camera named `"Garage"` in the config can be found at.
///
/// `rtsp://my.ip.address:8554/Garage`
///
/// With the lower resolution stream at
///
/// `rtsp://my.ip.address:8554/Garage/subStream`
///
/// # Usage
///
/// To start the subcommand use the following in a shell.
///
/// ```bash
/// neolink rtsp --config=config.toml
/// ```
///
/// # Example Config
///
/// ```toml
// [[cameras]]
// name = "Cammy"
// username = "****"
// password = "****"
// address = "****:9000"
//   [cameras.pause]
//   on_motion = false
//   on_client = false
//   mode = "none"
//   timeout = 1.0
// ```
//
// - When `on_motion` is true the camera will pause streaming when motion is stopped and resume it when motion is started
// - When `on_client` is true the camera will pause while there is no client connected.
// - `timeout` handels how long to wait after motion stops before pausing the stream
// - `mode` has the following values:
//   - `"black"`: Switches to a black screen. Requires more cpu as the stream is fully reencoded
//   - `"still"`: Switches to a still image. Requires more cpu as the stream is fully reencoded
//   - `"test"`: Switches to the gstreamer test image. Requires more cpu as the stream is fully reencoded
//   - `"none"`: Resends the last iframe the camera. This does not reencode at all.  **Most use cases should use this one as it has the least effort on the cpu and gives what you would expect**
//
use anyhow::{Context, Result};
use log::*;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
mod audio_tests;
mod cmdline;
mod factory;
mod gst;
mod stream;

use crate::common::{NeoInstance, NeoReactor};
use stream::*;

use super::config::{AudioCodec, CameraConfig, StreamConfig, UserConfig};
pub(crate) use cmdline::Opt;
use gst::NeoRtspServer;

type AnyResult<T> = anyhow::Result<T, anyhow::Error>;

/// Entry point for the rtsp subcommand
///
/// Opt is the command line options
pub(crate) async fn main(_opt: Opt, reactor: NeoReactor) -> Result<()> {
    let rtsp = Arc::new(NeoRtspServer::new()?);

    let global_cancel = CancellationToken::new();

    let mut set = JoinSet::new();

    // Thread for the TLS from the config
    let mut thread_config = reactor.config().await?;
    let thread_cancel = global_cancel.clone();
    let thread_rtsp = rtsp.clone();
    thread_rtsp.set_up_tls(&thread_config.borrow_and_update().clone())?;
    set.spawn(async move {
        tokio::select! {
            _ = thread_cancel.cancelled() => AnyResult::Ok(()),
            v = async {
                loop {
                    thread_config.changed().await?;
                    if let Err(e) = thread_rtsp.set_up_tls(&thread_config.borrow().clone()) {
                        log::error!("Could not setup TLS: {e}");
                    }
                }
            } => v
        }
    });

    // A camera with no explicit allowlist grants anonymous access only
    // when no users exist. Install the credentials before mounting any path.
    let mut thread_config = reactor.config().await?;
    let rtsp_config = thread_config.borrow_and_update().clone();
    let mut cameras = HashMap::new();
    configure(&rtsp, &reactor, &rtsp_config, &mut cameras).await?;

    let thread_cancel = global_cancel.clone();
    let thread_rtsp = rtsp.clone();
    set.spawn(async move {
        loop {
            tokio::select! {
                _ = thread_cancel.cancelled() => return AnyResult::Ok(()),
                changed = thread_config.changed() => {
                    changed.context("Camera config watcher")?;
                    let config = thread_config.borrow_and_update().clone();
                    configure(&thread_rtsp, &reactor, &config, &mut cameras).await?;
                }
            }
        }
    });

    info!(
        "Starting RTSP Server at {}:{}",
        &rtsp_config.bind_addr, rtsp_config.bind_port,
    );

    let bind_addr = rtsp_config.bind_addr.clone();
    let bind_port = rtsp_config.bind_port;
    rtsp.run(&bind_addr, bind_port).await?;
    let thread_rtsp = rtsp.clone();
    set.spawn(async move { thread_rtsp.join().await });

    while let Some(joined) = set
        .join_next()
        .await
        .map(|s| s.map_err(anyhow::Error::from))
    {
        match &joined {
            Err(e) | Ok(Err(e)) => {
                // Panicked or error in task
                // Cancel all and await terminate
                log::error!("Error: {e}");
                global_cancel.cancel();
                rtsp.quit().await?;
            }
            Ok(Ok(_)) => {
                // All good
            }
        }
    }

    Ok(())
}

/// This keeps the users in rtsp and the config in sync
async fn apply_users(rtsp: &NeoRtspServer, curr_users: &HashSet<UserConfig>) -> AnyResult<()> {
    // Add those missing
    for user in curr_users.iter() {
        log::debug!("Adding user {} to rtsp server", user.name);
        rtsp.add_user(&user.name, &user.pass.clone().unwrap_or_default())
            .await?;
    }
    // Remove unused
    let rtsp_users = rtsp.get_users().await?;
    for user in rtsp_users {
        if !curr_users.iter().any(|a| a.name == user) {
            log::debug!("Removing user {} from rtsp server", user);
            rtsp.remove_user(&user).await?;
        }
    }
    Ok(())
}

// The reactor may reuse a camera task for a new address. Never carry
// stream capabilities or existing readers over to a different channel.
#[derive(PartialEq)]
struct Source {
    address: Option<String>,
    uid: Option<String>,
    channel: u8,
}

impl From<&CameraConfig> for Source {
    fn from(config: &CameraConfig) -> Self {
        Self {
            address: config.camera_addr.clone(),
            uid: config.camera_uid.clone(),
            channel: config.channel_id,
        }
    }
}

struct RunningCamera {
    camera: NeoInstance,
    source: Source,
    learned: LearnedStreams,
    settings: RestartKey,
    access: MountAccess,
    task: JoinHandle<()>,
}

impl Drop for RunningCamera {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn permitted_users(config: &CameraConfig, users: &HashSet<String>) -> HashSet<String> {
    match &config.permitted_users {
        Some(p) if p.iter().any(|u| u == "anyone") => users.clone(),
        Some(p) => p
            .iter()
            .filter(|u| u.as_str() == "anonymous" || users.contains(*u))
            .cloned()
            .collect(),
        None if users.is_empty() => ["anonymous".to_string()].iter().cloned().collect(),
        None => users.clone(),
    }
}

/// Mounting does no camera I/O. Publish every initial path before accepting
/// clients, and retire an old mount before installing its replacement.
async fn configure(
    rtsp: &NeoRtspServer,
    reactor: &NeoReactor,
    config: &crate::config::Config,
    cameras: &mut HashMap<String, RunningCamera>,
) -> Result<()> {
    let users = config.users.iter().cloned().collect::<HashSet<_>>();
    // Revoke retiring mounts before enabling any new credentials.
    let names = users
        .iter()
        .map(|user| user.name.clone())
        .filter(|name| name != "anyone" && name != "anonymous")
        .collect::<HashSet<_>>();
    let mut previous = std::mem::take(cameras);
    let mut retained = Vec::new();
    let mut wanted = Vec::new();
    for conf in config.cameras.iter().filter(|c| c.enabled) {
        let name = &conf.name;
        let camera = match reactor.get(name).await {
            Ok(camera) => camera,
            Err(err) => {
                // A newer update can remove a camera during this pass.
                log::warn!("{name}: Cannot attach camera: {err}");
                continue;
            }
        };
        let settings = RestartKey::of(conf);
        let source = Source::from(conf);
        let allowed = permitted_users(conf, &names);
        let mut learned = LearnedStreams::default();
        if let Some(mut running) = previous.remove(name) {
            if running.source == source && running.camera.camera().same_channel(&camera.camera()) {
                if !running.task.is_finished()
                    && running.settings == settings
                    && running.access.retains_all(&allowed)
                {
                    retained.push((name, running, allowed));
                    continue;
                }
                learned = running.learned.clone();
            }
            running.task.abort();
            let _ = (&mut running.task).await;
        }
        wanted.push((name, camera, source, settings, allowed, learned));
    }
    for (_, mut running) in previous {
        running.task.abort();
        let _ = (&mut running.task).await;
    }

    apply_users(rtsp, &users).await?;
    // Grant access only after replacing credentials. Keeping these factories
    // alive preserves the shared media and existing viewers.
    for (name, running, allowed) in retained {
        running.access.grant(allowed);
        cameras.insert(name.clone(), running);
    }
    if config.certificate.is_none() && !users.is_empty() {
        warn!(
            "Without a server certificate, usernames and passwords will be exchanged in plaintext!"
        );
    }
    for (name, camera, source, settings, users, learned) in wanted {
        let mounts = CameraMounts::new(
            camera.clone(),
            rtsp,
            name,
            &settings,
            users,
            learned.clone(),
        )
        .await;
        match mounts {
            Ok(mounts) => {
                let access = mounts.access.clone();
                let task = tokio::spawn(mounts.run());
                cameras.insert(
                    name.clone(),
                    RunningCamera {
                        camera,
                        source,
                        learned,
                        settings,
                        access,
                        task,
                    },
                );
            }
            Err(err) => log::warn!("{name}: Cannot mount camera: {err}"),
        }
    }
    Ok(())
}

/// The camera settings that shape its RTSP mounts and pipelines. A change to
/// any of them remounts the camera, so the next client gets a pipeline built
/// from the new settings instead of a cached one.
#[derive(Clone, Debug, PartialEq)]
struct RestartKey {
    stream: StreamConfig,
    splash: Option<String>,
    audio_codec: AudioCodec,
}

impl RestartKey {
    fn of(config: &CameraConfig) -> Self {
        Self {
            stream: config.stream,
            splash: config
                .show_rtsp_splash()
                .then(|| config.splash_pattern.to_string()),
            audio_codec: config.audio_codec,
        }
    }
}

#[cfg(test)]
mod restart_key_tests {
    use super::{AudioCodec, CameraConfig, RestartKey, StreamConfig};

    fn camera() -> CameraConfig {
        let config: crate::config::Config = toml::from_str(
            "[[cameras]]\nname = \"cam\"\nusername = \"admin\"\naddress = \"192.0.2.1:9000\"\n",
        )
        .unwrap();
        config.cameras[0].clone()
    }

    #[test]
    fn first_mount_uses_configured_roles() {
        let mut cam = camera();
        let everyone = ["reader".to_owned(), "staff".to_owned()]
            .iter()
            .cloned()
            .collect();
        assert_eq!(super::permitted_users(&cam, &everyone), everyone);
        assert!(!super::permitted_users(&cam, &everyone).contains("anonymous"));
        cam.permitted_users = Some(vec!["reader".to_owned()]);
        let selected = super::permitted_users(&cam, &everyone);
        assert_eq!(selected.len(), 1);
        assert!(selected.contains("reader"));
        cam.permitted_users = Some(vec!["anyone".to_owned()]);
        assert_eq!(super::permitted_users(&cam, &everyone), everyone);
        cam.permitted_users = None;
        assert!(super::permitted_users(&cam, &Default::default()).contains("anonymous"));
    }

    #[test]
    fn removed_login_retires_an_explicit_role() {
        let mut cam = camera();
        cam.permitted_users = Some(vec!["reader".into(), "staff".into()]);
        let staff = std::iter::once("staff".to_owned()).collect();
        assert_eq!(super::permitted_users(&cam, &staff), staff);
        assert!(super::permitted_users(&cam, &Default::default()).is_empty());
        cam.permitted_users = Some(vec!["reader".into(), "anonymous".into()]);
        assert!(super::permitted_users(&cam, &staff).contains("anonymous"));
    }

    #[test]
    fn retain_only_existing_viewers_when_access_expands() {
        let mut cam = camera();
        let staff = std::collections::HashSet::from(["staff".into()]);
        let both = std::collections::HashSet::from(["staff".into(), "reader".into()]);
        let access = super::MountAccess::default();
        access.grant(super::permitted_users(&cam, &staff));
        assert!(access.retains_all(&super::permitted_users(&cam, &both)));

        let settings = RestartKey::of(&cam);
        cam.permitted_users = Some(vec!["staff".into(), "reader".into()]);
        assert_eq!(settings, RestartKey::of(&cam));
        let expanded = super::permitted_users(&cam, &both);
        assert!(access.retains_all(&expanded));
        access.grant(expanded);
        assert!(!access.retains_all(&staff));

        // With no configured logins the default reader is anonymous.
        // Adding the first login revokes that reader.
        let anonymous = super::MountAccess::default();
        anonymous.grant(super::permitted_users(&camera(), &Default::default()));
        assert!(!anonymous.retains_all(&staff));
    }

    #[test]
    fn capabilities_belong_to_one_camera_channel() {
        let before = camera();
        let source = super::Source::from(&before);
        let mut changed = before.clone();
        changed.stream = StreamConfig::Sub;
        assert!(source == super::Source::from(&changed));
        changed.channel_id += 1;
        assert!(source != super::Source::from(&changed));
        changed = before.clone();
        changed.camera_uid = Some("other".to_owned());
        assert!(source != super::Source::from(&changed));
        changed = before;
        changed.camera_addr = Some("192.0.2.2:9000".to_owned());
        assert!(source != super::Source::from(&changed));
    }

    #[test]
    fn audio_codec_change_remounts() {
        let before = camera();
        let mut after = before.clone();
        after.audio_codec = AudioCodec::Pcmu;
        assert_ne!(RestartKey::of(&before), RestartKey::of(&after));
    }

    #[test]
    fn stream_and_splash_changes_still_remount() {
        let before = camera();
        let mut stream = before.clone();
        stream.stream = StreamConfig::Sub;
        let mut splash = before.clone();
        splash.use_splash = !before.use_splash;
        for after in [stream, splash] {
            assert_ne!(RestartKey::of(&before), RestartKey::of(&after));
        }
    }

    #[test]
    fn an_idle_camera_must_have_a_real_factory_to_wake_it() {
        let mut config = camera();
        config.use_splash = true;
        let connected = RestartKey::of(&config);
        assert!(connected.splash.is_some());
        config.idle_disconnect = true;
        let idle = RestartKey::of(&config);
        assert!(idle.splash.is_none());
        assert_ne!(connected, idle);
        config.use_splash = false;
        assert_eq!(idle, RestartKey::of(&config));
    }

    #[test]
    fn unrelated_change_does_not_remount() {
        let before = camera();
        let mut after = before.clone();
        after.debug = !before.debug;
        assert_eq!(RestartKey::of(&before), RestartKey::of(&after));
    }
}
