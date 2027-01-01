use anyhow::anyhow;
use gstreamer_rtsp_server::{prelude::*, RTSPMountPoints};
use neolink_core::bc_protocol::StreamKind;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tokio::time::{interval, Duration};
use tokio_util::sync::CancellationToken;

use super::{
    factory::*,
    gst::{NeoMediaFactory, NeoRtspServer},
    RestartKey,
};
use crate::{common::NeoInstance, AnyResult};

// Save all advertised kinds, even if only one was enabled when the camera
// was awake. A later selection can then wake it through a real factory.
fn advertised<'a>(names: impl Iterator<Item = &'a str>) -> HashSet<StreamKind> {
    let names = names.collect::<HashSet<_>>();
    [StreamKind::Main, StreamKind::Sub, StreamKind::Extern]
        .iter()
        .copied()
        .filter(|kind| names.contains(kind.to_string().as_str()))
        .collect()
}
/// Keep known camera capabilities across role and audio changes. A sleeping
/// camera cannot answer a passive query until a real client wakes it.
pub(super) type LearnedStreams = Arc<Mutex<HashSet<StreamKind>>>;

/// Serialize role changes with the handoff from splash to real video.
/// A factory registered after a grant must receive the same permissions.
#[derive(Clone, Default)]
pub(super) struct MountAccess(Arc<Mutex<Access>>);

#[derive(Default)]
struct Access {
    users: HashSet<String>,
    factories: Vec<gstreamer::glib::WeakRef<NeoMediaFactory>>,
}

impl MountAccess {
    fn register(&self, factory: &NeoMediaFactory) {
        let mut access = self.0.lock().unwrap();
        factory.set_permitted_roles(&access.users);
        access.factories.push(factory.downgrade());
    }

    pub(super) fn retains_all(&self, users: &HashSet<String>) -> bool {
        self.0.lock().unwrap().users.is_subset(users)
    }

    pub(super) fn grant(&self, users: HashSet<String>) {
        let mut access = self.0.lock().unwrap();
        if users == access.users {
            return;
        }
        debug_assert!(access.users.is_subset(&users));
        for factory in access.factories.iter().filter_map(|f| f.upgrade()) {
            factory.set_permitted_roles(&users);
        }
        access.users = users;
    }
}

pub(super) struct CameraMounts {
    learned: LearnedStreams,
    camera: NeoInstance,
    mounts: RTSPMountPoints,
    name: String,
    pub(super) access: MountAccess,
    paths: Vec<String>,
    waiting: Vec<(StreamKind, Vec<String>)>,
    cancel: CancellationToken,
}

impl CameraMounts {
    pub(super) async fn new(
        camera: NeoInstance,
        rtsp: &NeoRtspServer,
        name: &str,
        config: &RestartKey,
        users: HashSet<String>,
        learned: LearnedStreams,
    ) -> AnyResult<Self> {
        let mut this = Self {
            learned,
            camera,
            mounts: rtsp
                .mount_points()
                .ok_or(anyhow!("RTSP server lacks mount point"))?,
            name: name.to_owned(),
            access: MountAccess::default(),
            paths: Vec::new(),
            waiting: Vec::new(),
            cancel: CancellationToken::new(),
        };
        this.access.grant(users);
        let splash = if let Some(pattern) = &config.splash {
            let factory = make_dummy_factory(pattern.clone()).await?;
            this.access.register(&factory);
            Some(factory)
        } else {
            None
        };

        for (kind, paths) in config.stream.rtsp_paths(name) {
            let known = this.learned.lock().unwrap().contains(&kind);
            if let Some(factory) = splash.as_ref().filter(|_| !known) {
                for path in &paths {
                    this.mounts.add_factory(path, factory.clone());
                }
                this.waiting.push((kind, paths.clone()));
            } else {
                // A request already inside a dummy factory cannot follow a
                // mount replacement. Let the authorized real builder wait.
                this.mount_stream(kind, &paths).await?;
            }
            this.paths.extend(paths);
        }
        Ok(this)
    }

    async fn mount_stream(&self, kind: StreamKind, paths: &[String]) -> AnyResult<()> {
        let factory = make_factory(
            self.camera.clone(),
            kind,
            self.cancel.clone(),
            self.name.clone(),
        )
        .await?;
        factory.share_aliases(&paths[0]);
        self.access.register(&factory);
        for path in paths {
            self.mounts.add_factory(path, factory.clone());
        }
        log::info!("{}: Available at {}", self.name, paths.join(", "));
        Ok(())
    }

    /// Only splash cameras need the background query to replace their
    /// placeholder. Each real factory already asks for its own stream info.
    pub(super) async fn run(mut self) {
        let mut tick = interval(Duration::from_secs(15));
        while !self.waiting.is_empty() {
            tick.tick().await;
            let result = self
                .camera
                .run_passive_task(|cam| Box::pin(async move { Ok(cam.get_stream_info().await?) }))
                .await;
            let info = match result {
                Ok(info) => info,
                Err(err) => {
                    log::warn!("{}: Could not get stream info: {err}", self.name);
                    continue;
                }
            };
            let kinds = advertised(
                info.stream_infos
                    .iter()
                    .flat_map(|info| &info.encode_tables)
                    .map(|encode| encode.name.as_str()),
            );
            self.learned.lock().unwrap().extend(kinds.iter().copied());
            for (kind, paths) in std::mem::take(&mut self.waiting) {
                if kinds.contains(&kind) {
                    if let Err(err) = self.mount_stream(kind, &paths).await {
                        log::warn!("{}: Could not mount {kind}: {err}", self.name);
                        self.waiting.push((kind, paths));
                    }
                } else {
                    self.waiting.push((kind, paths));
                }
            }
        }
        std::future::pending().await
    }
}

impl Drop for CameraMounts {
    fn drop(&mut self) {
        self.cancel.cancel();
        for path in &self.paths {
            self.mounts.remove_factory(path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::StreamConfig;

    #[tokio::test]
    async fn a_grant_reaches_live_video_and_the_pending_splash_replacement() {
        let rtsp = NeoRtspServer::new().unwrap();
        let camera = NeoInstance::new(
            tokio::sync::watch::channel(std::sync::Weak::new()).1,
            tokio::sync::mpsc::channel(1).0,
            CancellationToken::new(),
        )
        .unwrap();
        let settings = RestartKey {
            stream: StreamConfig::Both,
            splash: Some("snow".into()),
            audio_codec: Default::default(),
        };
        let learned = LearnedStreams::default();
        learned.lock().unwrap().insert(StreamKind::Main);
        let mounts = CameraMounts::new(
            camera,
            &rtsp,
            "gate",
            &settings,
            HashSet::from(["alice".into()]),
            learned,
        )
        .await
        .unwrap();
        let at = |path| {
            mounts
                .mounts
                .match_(path)
                .0
                .downcast::<NeoMediaFactory>()
                .unwrap()
        };
        let playing = at("/gate/main");
        let splash = at("/gate/sub");
        assert_ne!(playing, splash);
        assert!(playing.can_construct("alice"));
        assert!(!playing.can_construct("bob"));

        let access = mounts.access.clone();
        let allowed = HashSet::from(["alice".into(), "bob".into()]);
        assert!(access.retains_all(&allowed));
        access.grant(allowed);
        assert_eq!(playing, at("/gate/MainStream"));
        assert_eq!(splash, at("/gate/SubStream"));
        let (kind, paths) = &mounts.waiting[0];
        mounts.mount_stream(*kind, paths).await.unwrap();
        let replacement = at("/gate/sub");
        assert_ne!(splash, replacement);
        for factory in [playing, splash, replacement] {
            assert!(factory.can_construct("alice"));
            assert!(factory.can_construct("bob"));
            assert!(!factory.can_construct("anonymous"));
        }
        assert!(!mounts.cancel.is_cancelled());
        assert!(!access.retains_all(&HashSet::from(["bob".into()])));
    }

    #[test]
    fn switching_after_sleep_uses_every_advertised_kind() {
        let known = advertised(["mainStream", "subStream", "unexpected"].iter().copied());
        assert_eq!(known.len(), 2);
        for selection in [StreamConfig::Main, StreamConfig::Sub] {
            let paths = selection.rtsp_paths("gate");
            assert_eq!(paths.len(), 1);
            assert!(known.contains(&paths[0].0));
        }
        assert!(!known.contains(&StreamKind::Extern));
    }

    #[test]
    fn only_enabled_streams_get_paths_and_the_root_has_one_owner() {
        for (selection, root, count) in [
            (StreamConfig::Main, StreamKind::Main, 1),
            (StreamConfig::Both, StreamKind::Main, 2),
            (StreamConfig::All, StreamKind::Main, 3),
            (StreamConfig::Sub, StreamKind::Sub, 1),
            (StreamConfig::Extern, StreamKind::Extern, 1),
        ] {
            let active = selection.as_stream_kinds();
            let routes = selection.rtsp_paths("gate");
            assert_eq!(routes.len(), count);
            for (kind, paths) in routes {
                assert!(active.contains(&kind));
                assert_eq!(paths.len(), if kind == root { 7 } else { 6 });
                assert_eq!(paths.contains(&"/gate".to_string()), kind == root);
                assert!(paths.contains(&format!("/gate/{kind}")));
            }
        }
        assert!(StreamConfig::None.rtsp_paths("gate").is_empty());
    }
}
