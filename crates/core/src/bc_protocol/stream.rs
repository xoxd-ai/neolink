use super::{BcCamera, Error, Result};
use crate::{
    bc::{model::*, xml::*},
    bcmedia::model::*,
};
use futures::stream::StreamExt;
use tokio::sync::mpsc::{channel, Receiver};
use tokio::task::{self, JoinHandle};
use tokio_util::sync::CancellationToken;

/// The stream names supported by BC
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum StreamKind {
    /// This is the HD stream
    Main,
    /// This is the SD stream
    Sub,
    /// This stream represents a balance between SD and HD
    ///
    /// It is only available on some camera. If the camera doesn't
    /// support it the stream will be the same as the SD stream
    Extern,
}

impl std::fmt::Display for StreamKind {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            StreamKind::Main => write!(f, "mainStream"),
            StreamKind::Sub => write!(f, "subStream"),
            StreamKind::Extern => write!(f, "externStream"),
        }
    }
}

/// A handle on currently streaming data
///
/// The data can be pulled using `get_data` which returns raw BcMedia packets
///
/// When this object is dropped the streaming is stopped
pub struct StreamData {
    handle: Option<JoinHandle<Result<()>>>,
    rx: Receiver<Result<BcMedia>>,
    abort_handle: CancellationToken,
}

impl StreamData {
    /// Pull data from the camera's buffer
    /// This returns raw BcMedia packets
    pub async fn get_data(&mut self) -> Result<Result<BcMedia>> {
        if self.handle.as_ref().is_some_and(|task| !task.is_finished()) {
            if let Some(data) = self.rx.recv().await {
                return Ok(data);
            }
        }
        // The sender can close while recv is pending. Preserve a rejected
        // START in either ordering so the caller knows whether it can retry.
        self.abort_handle.cancel();
        if let Some(handle) = self.handle.take() {
            handle.await??;
        }
        Err(Error::StreamFinished)
    }

    /// Attempts to gracefully shutdown this will cancel the background task and send
    /// the Stop command to the camera
    pub async fn shutdown(&mut self) -> Result<()> {
        self.abort_handle.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await?;
        }
        Ok(())
    }
}

impl Drop for StreamData {
    fn drop(&mut self) {
        log::trace!("Drop StreamData");
        self.abort_handle.cancel();
        if let Some(handle) = self.handle.take() {
            let _gt = tokio::runtime::Handle::current().enter();
            tokio::task::spawn(async move {
                let _ = handle.await;
            });
        }
        log::trace!("Dropped MotionData");
    }
}

impl BcCamera {
    ///
    /// Starts the video stream
    ///
    /// Dropping the returned object stops the stream. On one connection a
    /// second request for the same stream waits for the previous STOP to
    /// complete or time out before starting. Different streams can overlap.
    ///
    /// Use [`StreamData::get_data`] to read frames.
    ///
    /// The buffer_size represents number of compete messages so 1 would be one complete message
    /// which may be a single audio frame or a whole video key frame. If 0 a default of 100 is used
    ///
    /// A value of scrict=true will mean that the stream will error if the underlying stream is not
    /// as expected
    pub async fn start_video(
        &self,
        stream: StreamKind,
        mut buffer_size: usize,
        strict: bool,
    ) -> Result<StreamData> {
        if let Err(e) = self.has_ability_rw("preview").await {
            if self.has_ability_ro("streamTable").await.is_err() {
                return Err(e);
            }
        }

        let connection = self.get_connection();
        let msg_num = self.new_message_num();

        let abort_handle = CancellationToken::new();
        let abort_handle_thread = abort_handle.clone();

        if buffer_size == 0 {
            buffer_size = 100;
        }
        let (tx, rx) = channel(buffer_size);
        let channel_id = self.channel_id;

        let handle = task::spawn(async move {
            let _handle = tokio::select! {
                biased;
                _ = abort_handle_thread.cancelled() => return Ok(()),
                guard = connection.lock_video(stream) => guard,
            };
            let mut sub_video = tokio::select! {
                biased;
                _ = abort_handle_thread.cancelled() => return Ok(()),
                sub = connection.subscribe(MSG_ID_VIDEO, msg_num) => sub?,
            };

            // On an E1 and swann cameras:
            //  - mainStream always has a value of 0
            //  - subStream always has a value of 1
            //  - There is no externStram
            // On a B800:
            //  - mainStream is 0
            //  - subStream is 0
            //  - externStream is 0
            let stream_code = match stream {
                StreamKind::Main => 0,
                StreamKind::Sub => 1,
                StreamKind::Extern => 0,
            };

            // Theses are the numbers used with the official client
            // On an E1 and swann cameras:
            //  - mainStream always has a value of 0
            //  - subStream always has a value of 1
            //  - There is no externStram
            // On a B800:
            //  - mainStream is 0
            //  - subStream is 256
            //  - externStram is 1024
            let handle = match stream {
                StreamKind::Main => 0,
                StreamKind::Sub => 256,
                StreamKind::Extern => 1024,
            };

            let stream_name = match stream {
                StreamKind::Main => "mainStream",
                StreamKind::Sub => "subStream",
                StreamKind::Extern => "externStream",
            }
            .to_string();

            let start_video = Bc::new_from_xml(
                BcMeta {
                    msg_id: MSG_ID_VIDEO,
                    channel_id,
                    msg_num,
                    stream_type: stream_code,
                    response_code: 0,
                    class: 0x6414, // IDK why
                },
                BcXml {
                    preview: Some(Preview {
                        version: xml_ver(),
                        channel_id,
                        handle,
                        stream_type: Some(stream_name),
                    }),
                    ..Default::default()
                },
            );

            tokio::select! {
                biased;
                _ = abort_handle_thread.cancelled() => return Ok(()),
                sent = sub_video.send(start_video) => sent?,
            }

            // Once START has been sent, the camera may already be streaming
            // even if its acknowledgement is lost. Cancellation must still
            // reach STOP without waiting for that acknowledgement.
            let reply = tokio::select! {
                biased;
                _ = abort_handle_thread.cancelled() => None,
                msg = sub_video.recv() => Some(msg?),
            };
            if let Some(msg) = reply {
                if msg.meta.response_code == 400 {
                    // Like the stream table, START can be refused during wakeup.
                    return Err(Error::CameraServiceUnavailable {
                        id: msg.meta.msg_id,
                        code: msg.meta.response_code,
                    });
                }
                if msg.meta.response_code != 200 {
                    return Err(Error::UnintelligibleReply {
                        reply: std::sync::Arc::new(Box::new(msg)),
                        why: "The camera did not accept the stream start command.",
                    });
                }
                let mut media_sub = sub_video.bcmedia_stream(strict);

                tokio::select! {
                    _ = abort_handle_thread.cancelled() => {},
                    _ = async {
                        while let Some(bc_media) = media_sub.next().await {
                            // We now have a complete interesting packet. Send it to on the callback
                            if tx.send(bc_media).await.is_err() {
                                break; // Connection dropped
                            }
                        }
                    } => {}
                }
            }

            // Release a poller blocked on the full video queue so it can
            // process the STOP subscription on the same connection.
            drop(sub_video);
            let stop_video = Bc::new_from_xml(
                BcMeta {
                    msg_id: MSG_ID_VIDEO_STOP,
                    channel_id,
                    msg_num,
                    stream_type: stream_code,
                    response_code: 0,
                    class: 0x6414, // IDK why
                },
                BcXml {
                    preview: Some(Preview {
                        version: xml_ver(),
                        channel_id,
                        handle,
                        stream_type: None,
                    }),
                    ..Default::default()
                },
            );
            tokio::select! {
                v = async {
                    let mut sub_stop = connection.subscribe(MSG_ID_VIDEO_STOP, msg_num).await?;
                    sub_stop.send(stop_video).await?;
                    loop {
                        let msg = sub_stop.recv().await?;
                        if let BcMeta {
                            response_code: 200,
                            msg_id: MSG_ID_VIDEO_STOP,
                            ..
                        } = msg.meta {
                            return Ok(());
                        }
                        else if let BcMeta {
                            msg_id: MSG_ID_VIDEO_STOP,
                            ..
                        }   = msg.meta {
                            return Err(Error::CameraServiceUnavailable{
                                id: msg.meta.msg_id,
                                code: msg.meta.response_code,
                            });
                        }
                    }
                } => v,
                _ = tokio::time::sleep(tokio::time::Duration::from_secs(2)) => {Ok(())},
            }?;

            Ok(())
        });

        Ok(StreamData {
            handle: Some(handle),
            rx,
            abort_handle,
        })
    }

    /// Stop a camera from sending more stream data.
    pub async fn stop_video(&self, stream: StreamKind) -> Result<()> {
        if let Err(e) = self.has_ability_rw("preview").await {
            if self.has_ability_ro("streamTable").await.is_err() {
                return Err(e);
            }
        }
        let connection = self.get_connection();
        let msg_num = self.new_message_num();
        let mut sub_video = connection.subscribe(MSG_ID_VIDEO_STOP, msg_num).await?;

        // On an E1 and swann cameras:
        //  - mainStream always has a value of 0
        //  - subStream always has a value of 1
        //  - There is no externStram
        // On a B800:
        //  - mainStream is 0
        //  - subStream is 0
        //  - externStream is 0
        let stream_code = match stream {
            StreamKind::Main => 0,
            StreamKind::Sub => 1,
            StreamKind::Extern => 0,
        };

        // Theses are the numbers used with the official client
        // On an E1 and swann cameras:
        //  - mainStream always has a value of 0
        //  - subStream always has a value of 1
        //  - There is no externStram
        // On a B800:
        //  - mainStream is 0
        //  - subStream is 256
        //  - externStram is 1024
        let handle = match stream {
            StreamKind::Main => 0,
            StreamKind::Sub => 256,
            StreamKind::Extern => 1024,
        };

        let stop_video = Bc::new_from_xml(
            BcMeta {
                msg_id: MSG_ID_VIDEO_STOP,
                channel_id: self.channel_id,
                msg_num,
                stream_type: stream_code,
                response_code: 0,
                class: 0x6414, // IDK why
            },
            BcXml {
                preview: Some(Preview {
                    version: xml_ver(),
                    channel_id: self.channel_id,
                    handle,
                    stream_type: None,
                }),
                ..Default::default()
            },
        );

        sub_video.send(stop_video).await?;

        let reply = sub_video.recv().await?;
        if reply.meta.response_code != 200 {
            return Err(Error::CameraServiceUnavailable {
                id: reply.meta.msg_id,
                code: reply.meta.response_code,
            });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bc_protocol::test_util::FakeCamera;
    use tokio::time::{sleep, timeout, Duration};

    #[tokio::test(start_paused = true)]
    async fn a_late_stop_cannot_cancel_the_next_viewer() {
        // A STOP refers to a fixed stream handle. Withhold both replies
        // so the old request spends the full two seconds tearing down.
        let fake = FakeCamera::new(&["preview"], |_| Vec::new()).await.unwrap();
        let tick = Duration::from_millis(5);
        let open = |kind| fake.camera.start_video(kind, 1, true);
        let first = open(StreamKind::Main).await.unwrap();
        sleep(tick).await;
        assert_eq!(fake.received_ids(), [MSG_ID_VIDEO]);
        drop(first);
        sleep(tick).await;
        assert_eq!(fake.received_ids(), [MSG_ID_VIDEO, MSG_ID_VIDEO_STOP]);

        // An abandoned waiter must neither start video nor send a second STOP.
        let mut abandoned = open(StreamKind::Main).await.unwrap();
        sleep(tick).await;
        timeout(tick, abandoned.shutdown()).await.unwrap().unwrap();
        let next = open(StreamKind::Main).await.unwrap();
        sleep(tick).await;
        assert_eq!(fake.received_ids(), [MSG_ID_VIDEO, MSG_ID_VIDEO_STOP]);

        // The sub stream has its own handle and can start at once.
        let other = open(StreamKind::Sub).await.unwrap();
        sleep(tick).await;
        assert_eq!(
            fake.received_ids(),
            [MSG_ID_VIDEO, MSG_ID_VIDEO_STOP, MSG_ID_VIDEO]
        );
        sleep(Duration::from_secs(2)).await;
        assert_eq!(
            fake.received_ids(),
            [MSG_ID_VIDEO, MSG_ID_VIDEO_STOP, MSG_ID_VIDEO, MSG_ID_VIDEO]
        );
        drop((next, other));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_sends_stop_with_a_full_video_queue() {
        let frame = BcMedia::Iframe(BcMediaIframe {
            video_type: VideoType::H264,
            microseconds: 0,
            time: None,
            data: vec![0; 8],
        })
        .serialize(Vec::new())
        .unwrap();
        let fake = FakeCamera::new(&["preview"], move |request| {
            let meta = || BcMeta {
                response_code: 200,
                ..request.meta
            };
            let mut replies = vec![Bc::new_from_meta(meta())];
            if request.meta.msg_id == MSG_ID_VIDEO {
                // Fill both the video subscription and the poller's command queue.
                replies.extend(
                    (0..600)
                        .map(|_| Bc::new(meta(), None, Some(BcPayloads::Binary(frame.clone())))),
                );
            }
            replies
        })
        .await
        .unwrap();
        let mut stream = fake
            .camera
            .start_video(StreamKind::Main, 1, true)
            .await
            .unwrap();

        // Paused time advances only once the unread stream stalls the poller.
        let tick = Duration::from_millis(1);
        sleep(tick).await;
        let connection = fake.camera.get_connection();
        let probe = connection.subscribe(MSG_ID_VIDEO_STOP, u16::MAX);
        assert!(timeout(tick, probe).await.is_err());

        timeout(Duration::from_secs(1), stream.shutdown())
            .await
            .expect("STOP blocked behind unread video")
            .unwrap();
        assert_eq!(fake.received_ids(), [MSG_ID_VIDEO, MSG_ID_VIDEO_STOP]);
    }
}
