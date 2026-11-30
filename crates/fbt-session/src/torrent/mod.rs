//! One torrent: its public handle and the actor task behind it.
//!
//! - `actor`: the event loop, commands, state and status.
//! - `swarm`: connections within the limits, sending to and closing peers.
//! - `known`, `retries`, `peer`: the addresses to connect to, their retries
//!   and fallbacks, and one connection's state.
//! - `peers`: peer events, interest, choking and block requests.
//! - `data`: block buffering, piece verification and writes.
//! - `smartban`: who sent the blocks of a piece that failed its hash
//!   check, and which senders to ban.
//! - `serve`: answering block requests from peers.
//! - `metadata`: fetching a magnet's metadata from peers and serving ours
//!   (BEP 9).
//! - `announcer`, `tiers`: announcing to the trackers (BEP 12 tiers).
//! - `dht`: looking up and announcing on the session's DHT.
//! - `pex`: peer exchange (BEP 11) with connected peers.
//! - `deadline`: the pieces open file readers wait for, and when.
//! - `readers`: open file readers, their reads and read-ahead.
//! - `storage_ops`: moving the storage and renaming files.
//! - `webseed`: web seeds (BEP 19), fetched from as pseudo-peers.

mod actor;
mod announcer;
mod check;
mod commands;
mod data;
mod deadline;
mod dht;
mod holepunch;
mod known;
mod layers;
mod magnet;
mod metadata;
mod peer;
mod peers;
mod pex;
mod readers;
mod retries;
mod serve;
mod smartban;
mod storage_ops;
mod swarm;
mod tiers;
mod webseed;

pub(crate) use deadline::ReaderId;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use fbt_core::{Bitfield, InfoHashes};
use fbt_metainfo::{Metainfo, RelPath, sanitize_path};
use fbt_wire::Handshake;
use tokio::sync::{mpsc, oneshot, watch};

use crate::bandwidth::RateLimit;
use crate::error::{SessionError, StreamError};
use crate::event::PeerSource;
use crate::peer::conn::PeerStream;
use crate::session::{AddTorrent, Priority, RemoveMode, SessionInner, Shared, TorrentSource};
use crate::status::{FileStatus, PeerStatus, TorrentState, TorrentStatus, TrackerStatus};
use crate::storage::{MoveMode, Storage};
use crate::stream::reader::ReaderLink;
use crate::stream::{FileReader, ReadAhead};

/// Capacity of a torrent's command channel.
const COMMAND_QUEUE: usize = 64;

/// Handle to the actor, from the public handle and the listener.
#[derive(Debug)]
pub(crate) enum Cmd {
    Pause(oneshot::Sender<Result<(), SessionError>>),
    Resume(oneshot::Sender<Result<(), SessionError>>),
    Remove(RemoveMode, oneshot::Sender<Result<(), SessionError>>),
    Recheck(oneshot::Sender<Result<(), SessionError>>),
    Reannounce(oneshot::Sender<()>),
    Scrape(oneshot::Sender<()>),
    SetPriorities(Vec<Priority>, oneshot::Sender<Result<(), SessionError>>),
    /// Downloads one file's pieces in order, lowest index first.
    SetFileInOrder(usize, bool, oneshot::Sender<Result<(), SessionError>>),
    AddPeer(SocketAddr, oneshot::Sender<()>),
    Pieces(oneshot::Sender<Bitfield>),
    SetRateLimit(RateLimit, oneshot::Sender<()>),
    /// Peers discovered outside the torrent (local service discovery).
    FoundPeers(PeerSource, Vec<SocketAddr>),
    /// The session's IP filter changed: close the peers it blocks now.
    FilterChanged(oneshot::Sender<()>),
    /// The session's network stack changed: close the connections of older
    /// generations (all of them with `close_tcp`; with a change that is not
    /// the proxy, only the ones still being established), with
    /// [`DisconnectReason::NetworkChanged`](crate::DisconnectReason::NetworkChanged),
    /// and answer once done. The answer is what makes the change safe: the
    /// new stack is built only after every connection of the old one is
    /// gone.
    NetworkChanged {
        generation: u64,
        close_tcp: bool,
        tx: oneshot::Sender<()>,
    },
    /// The session's connection settings changed: close the peers the
    /// encryption policy in effect refuses (plaintext under `Forced`, encrypted under
    /// `Disabled`; `Preferred` closes nobody) and the peers beyond the
    /// per-torrent and global limits (`keep`, the number of peers the
    /// session allows this torrent to keep), reported with
    /// [`DisconnectReason::SettingsChanged`](crate::DisconnectReason::SettingsChanged),
    /// and answer once done. The answer is what makes the change safe: the
    /// setter waits for every torrent before it returns.
    ConnectionSettingsChanged {
        /// The number of peers this torrent may keep under the global limit.
        /// The torrent acts on the value in effect when it handles the
        /// command, not on a copy from when the change was sent.
        keep: usize,
        tx: oneshot::Sender<()>,
    },
    /// The session's disk settings changed: the setter waits for every
    /// torrent before it returns, so this arm flushes the torrent's dirty
    /// pieces and answers once they are on disk.
    DiskSettingsChanged {
        tx: oneshot::Sender<()>,
    },
    /// A new stack (generation `generation`) is installed: restart the DHT
    /// announcer and re-announce to the trackers and the DHT at once.
    NetworkReady(u64),
    /// Another torrent smart-banned a peer: close the peers the session's
    /// bans now block. Sent without waiting for an answer.
    BansChanged,
    /// Tests: the smart-ban trust points of the peer at this address.
    PeerTrust(SocketAddr, oneshot::Sender<i32>),
    /// Tests: how many piece layers the actor's metainfo holds.
    PieceLayersKnown(oneshot::Sender<usize>),
    /// Tests: how many times the actor's status tick has run.
    StatusTicks(oneshot::Sender<u64>),
    /// The number of peers this torrent holds a slot for now: connected
    /// ones and connections still in their handshake, not the ones closing.
    PeerCount(oneshot::Sender<usize>),
    /// An accepted connection whose handshake names this torrent.
    Incoming {
        /// Boxed: the MSE stream holds two RC4 states.
        stream: Box<PeerStream>,
        handshake: Handshake,
        addr: SocketAddr,
        /// The network stack generation the connection was accepted on
        /// (stamped at accept, not read here): an accept must not be
        /// attributed to a stack that has since been replaced.
        generation: u64,
    },
    Shutdown(oneshot::Sender<()>),
    /// Stops as `Shutdown` does, then answers with the resume data.
    ShutdownSave(oneshot::Sender<Result<Vec<u8>, SessionError>>),
    /// Every verified piece written, then the resume data.
    SaveResume(oneshot::Sender<Result<Vec<u8>, SessionError>>),
    /// A [`FileReader`] opens on file `file`, sharing `link`.
    OpenReader {
        file: usize,
        link: Arc<ReaderLink>,
        tx: oneshot::Sender<Result<ReaderId, SessionError>>,
    },
    /// A reader's link moved (seek, new piece or new read-ahead).
    ReaderMoved(ReaderId),
    /// A reader was dropped.
    CloseReader(ReaderId),
    /// `len` bytes at the torrent-global `offset`, within one piece; at
    /// most one in flight per reader.
    Read {
        reader: ReaderId,
        offset: u64,
        len: u32,
        tx: oneshot::Sender<Result<Bytes, StreamError>>,
    },
    /// Tests: the merged deadlines.
    DebugDeadlines(oneshot::Sender<Vec<(u32, Duration)>>),
    /// Moves the storage below `path`.
    MoveStorage {
        path: PathBuf,
        mode: MoveMode,
        tx: oneshot::Sender<Result<(), SessionError>>,
    },
    /// Renames file `index` to `path` (relative to the save path, already
    /// sanitised; the actor checks collisions).
    RenameFile {
        index: usize,
        path: RelPath,
        tx: oneshot::Sender<Result<(), SessionError>>,
    },
    /// The queue scheduler: stay stopped (`true`, the pause path) or run
    /// (`false`, the resume path). Held while the storage moves, the last
    /// one winning.
    SetQueued(bool),
    /// The queue scheduler: the torrent's queue position.
    SetQueuePosition(usize),
    /// Puts the torrent under the queue's control or takes it out (which
    /// unqueues it).
    SetAutoManaged(bool, oneshot::Sender<()>),
    /// Answers once every earlier command is applied, with the status
    /// published.
    Sync(oneshot::Sender<()>),
    /// Adds a web seed (or revives a retired one).
    AddWebSeed(String, oneshot::Sender<Result<(), SessionError>>),
    /// Removes a web seed.
    RemoveWebSeed(String, oneshot::Sender<()>),
    /// Every web seed's URL.
    WebSeeds(oneshot::Sender<Vec<String>>),
    /// Every file with its progress.
    Files(oneshot::Sender<Result<Vec<FileStatus>, SessionError>>),
    /// Every connected peer.
    Peers(oneshot::Sender<Vec<PeerStatus>>),
    /// What each (tracker, hash) last answered.
    Trackers(oneshot::Sender<Vec<TrackerStatus>>),
}

/// Where an added torrent starts in the session's queue.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueueStart {
    /// The queue's first pass keeps it stopped.
    pub queued: bool,
    pub position: usize,
}

#[derive(Debug)]
struct HandleInner {
    info_hashes: InfoHashes,
    /// Set by the actor once the metadata is known (at spawn for a
    /// `.torrent`).
    metainfo: Arc<OnceLock<Arc<Metainfo>>>,
    cmds: mpsc::Sender<Cmd>,
    status: watch::Receiver<TorrentStatus>,
    shared: Arc<Shared>,
    /// The session's registry, which holds the queue.
    session: Weak<SessionInner>,
}

/// A torrent in a [`Session`](crate::Session).
///
/// Cheap to clone. Commands go to the torrent's task and wait for it to
/// apply them; [`status`](Self::status) reads the latest snapshot without
/// waiting.
#[derive(Debug, Clone)]
pub struct TorrentHandle {
    inner: Arc<HandleInner>,
}

/// Starts the actor for `params` and returns its handle.
pub(crate) fn spawn(
    params: AddTorrent,
    storage: Option<Arc<dyn Storage>>,
    queue: QueueStart,
    shared: Arc<Shared>,
    session: Weak<SessionInner>,
) -> TorrentHandle {
    let ih = params.source.info_hashes();
    let (cmd_tx, cmd_rx) = mpsc::channel(COMMAND_QUEUE);
    let mut initial = match &params.source {
        // Its metadata is complete at once; layers it lacks come in beside
        // the download (see `TorrentStatus::layers_missing`).
        TorrentSource::Metainfo(m) => {
            let mut status = TorrentStatus::initial(ih, m.info.name.clone(), true);
            status.layers_missing = layers::missing_layer_count(m);
            status
        }
        TorrentSource::Magnet(m) => {
            TorrentStatus::initial(ih, m.display_name.clone().unwrap_or_default(), false)
        }
    };
    initial.save_path = params.save_path.clone();
    initial.queue_position = queue.position;
    initial.auto_managed = params.auto_managed;
    // Nothing saved yet; resume data is up to date until something changes.
    initial.need_save_resume = params.resume.is_none();
    let (status_tx, status_rx) = watch::channel(initial);
    let metainfo = Arc::new(OnceLock::new());
    let handle = TorrentHandle {
        inner: Arc::new(HandleInner {
            info_hashes: ih,
            metainfo: Arc::clone(&metainfo),
            cmds: cmd_tx,
            status: status_rx,
            shared: Arc::clone(&shared),
            session: session.clone(),
        }),
    };
    let mut actor = actor::Actor::new(
        params, storage, metainfo, shared, session, cmd_rx, status_tx,
    );
    actor.queued = queue.queued;
    actor.queue_position = queue.position;
    tokio::spawn(actor.run());
    handle
}

/// Piece priorities from file priorities: each piece takes the highest
/// priority among the non-pad files it overlaps; pieces overlapping only pad
/// files get 0. Empty `files` means every file is `Normal`.
pub(crate) fn piece_priorities(meta: &Metainfo, files: &[Priority]) -> Vec<u8> {
    let layout = meta.piece_layout();
    let file_layout = meta.file_layout();
    (0..layout.num_pieces())
        .map(|piece| {
            let off = layout.piece_offset(piece);
            let len = u64::from(layout.piece_size(piece));
            file_layout
                .map(off, len)
                .iter()
                .filter(|s| meta.info.files.get(s.file).is_some_and(|f| !f.pad))
                .map(|s| {
                    files
                        .get(s.file)
                        .copied()
                        .unwrap_or_default()
                        .piece_priority()
                })
                .max()
                .unwrap_or(0)
        })
        .collect()
}

impl TorrentHandle {
    /// The torrent's info hashes.
    pub fn info_hashes(&self) -> InfoHashes {
        self.inner.info_hashes
    }

    /// The torrent's metadata; `None` for a magnet until its metadata
    /// arrives ([`Event::MetadataReceived`](crate::Event::MetadataReceived)).
    ///
    /// Set once: piece layers the torrent builds or fetches later are not
    /// added to it (the torrent still uses them, and
    /// [`TorrentStatus::layers_missing`](crate::TorrentStatus::layers_missing)
    /// counts what is still out).
    pub fn metainfo(&self) -> Option<Arc<Metainfo>> {
        self.inner.metainfo.get().cloned()
    }

    /// The latest status snapshot. Still readable after removal or shutdown.
    pub fn status(&self) -> TorrentStatus {
        self.inner.status.borrow().clone()
    }

    /// The torrent's resume data, for
    /// [`AddTorrent::from_resume`](crate::AddTorrent::from_resume) in a
    /// later session: every verified piece is written and the storage
    /// flushed first, then the files' stamps
    /// ([`Storage::stamps`](crate::storage::Storage::stamps)) are taken
    /// with the rest of its state. Clears
    /// [`TorrentStatus::need_save_resume`]. The library never writes it
    /// anywhere.
    ///
    /// The saved pieces are trusted on restart (no check) only if nothing
    /// is written to the files after this: save after
    /// [`pause`](Self::pause), or use
    /// [`Session::shutdown_and_save`](crate::Session::shutdown_and_save).
    /// Data saved from a running torrent is still valid, but a file written
    /// after the save makes the next add check the torrent in full. While
    /// the torrent is checking, the pieces saved are those before the
    /// check (or its resume data's, or none) without stamps, so the next
    /// add checks again. Waits for a storage move, as
    /// [`move_storage`](Self::move_storage) describes.
    ///
    /// The data is decoded again before it is returned, so whatever this
    /// returns [`AddTorrent::from_resume`](crate::AddTorrent::from_resume)
    /// accepts; data it would refuse (an `info` dictionary over
    /// [`MAX_RESUME_BYTES`](crate::MAX_RESUME_BYTES), or more values than
    /// [`MAX_RESUME_ITEMS`](crate::MAX_RESUME_ITEMS)) fails here with
    /// [`SessionError::Resume`] instead.
    ///
    /// The v2 piece layers the torrent holds are saved too, those it
    /// fetched or built from verified data included, unless they would
    /// push the data over [`MAX_RESUME_BYTES`](crate::MAX_RESUME_BYTES):
    /// then they are left out. A restored v2-only torrent without one
    /// re-verifies what resume says it has and fetches the layer beside
    /// its next download; a hybrid builds it from data it verifies, so
    /// one whose pieces were trusted (nothing verified) lacks it until
    /// its next check or download of that file.
    pub async fn save_resume_data(&self) -> Result<Vec<u8>, SessionError> {
        self.call(Cmd::SaveResume).await?
    }

    /// Disconnects every peer and stops announcing.
    pub async fn pause(&self) -> Result<(), SessionError> {
        self.call(Cmd::Pause).await?
    }

    /// Undoes [`pause`](Self::pause); also clears a storage error. An
    /// auto-managed torrent returns to the session's queue: with no free
    /// slot for its position it resumes as
    /// [`TorrentState::Queued`](crate::TorrentState::Queued) without
    /// announcing.
    pub async fn resume(&self) -> Result<(), SessionError> {
        if let Ok(session) = self.session()
            && session.queue_on_resume(&self.inner.info_hashes)
        {
            self.send(Cmd::SetQueued(true)).await?;
        }
        self.call(Cmd::Resume).await?
    }

    /// Removes the torrent from the session, optionally deleting its files.
    ///
    /// Once the command is sent the removal completes even if this future
    /// is dropped: the torrent's task unregisters itself when it is done.
    pub async fn remove(&self, mode: RemoveMode) -> Result<(), SessionError> {
        self.call(|tx| Cmd::Remove(mode, tx)).await?
    }

    /// Disconnects every peer and checks the data again.
    ///
    /// Fails with [`SessionError::NoMetadata`] for a magnet whose metadata
    /// has not arrived.
    pub async fn force_recheck(&self) -> Result<(), SessionError> {
        if self.metainfo().is_none() {
            return Err(SessionError::NoMetadata);
        }
        self.call(Cmd::Recheck).await?
    }

    /// Announces to the trackers now.
    pub async fn force_reannounce(&self) -> Result<(), SessionError> {
        self.call(Cmd::Reannounce).await
    }

    /// Scrapes the first working tracker of each tier for this torrent's
    /// counts. Returns once the scrape is asked for; each tracker reports
    /// through [`Event::ScrapeReply`](crate::Event::ScrapeReply) or
    /// [`Event::ScrapeFailed`](crate::Event::ScrapeFailed)
    /// ([`EventMask::TRACKER`](crate::EventMask::TRACKER)). A torrent
    /// without trackers reports nothing. A scrape asked for while one is
    /// running replaces it.
    pub async fn scrape_trackers(&self) -> Result<(), SessionError> {
        self.call(Cmd::Scrape).await
    }

    /// Sets one priority per file (pad files included).
    ///
    /// Fails with [`SessionError::NoMetadata`] for a magnet whose metadata
    /// has not arrived.
    pub async fn set_file_priorities(&self, p: Vec<Priority>) -> Result<(), SessionError> {
        let num_files = self
            .metainfo()
            .ok_or(SessionError::NoMetadata)?
            .info
            .files
            .len();
        if p.len() != num_files {
            return Err(SessionError::InvalidPriorities {
                expected: num_files,
                got: p.len(),
            });
        }
        self.call(|tx| Cmd::SetPriorities(p, tx)).await?
    }

    /// Downloads one file's pieces in order: the file's pieces are picked
    /// and requested in order, lowest index first, ahead of other pieces of
    /// the same priority (`on`), or rarest first again (`!on`). The order
    /// they complete in is not guaranteed. Other files are not affected.
    /// Not saved in the resume data: it lasts until it is turned off or the
    /// torrent is removed or the session restarts.
    ///
    /// Fails with [`SessionError::NoMetadata`] for a magnet whose metadata has
    /// not arrived, and [`SessionError::InvalidFileIndex`] for a file past the end.
    pub async fn set_file_in_order(&self, file: usize, on: bool) -> Result<(), SessionError> {
        let files = self
            .metainfo()
            .ok_or(SessionError::NoMetadata)?
            .info
            .files
            .len();
        if file >= files {
            return Err(SessionError::InvalidFileIndex { index: file, files });
        }
        self.call(|tx| Cmd::SetFileInOrder(file, on, tx)).await?
    }

    /// Connects to a peer.
    pub async fn add_peer(&self, addr: SocketAddr) -> Result<(), SessionError> {
        self.call(|tx| Cmd::AddPeer(addr, tx)).await
    }

    /// The pieces verified so far (empty while checking, and with no bits
    /// at all before a magnet's metadata).
    pub async fn pieces(&self) -> Result<Bitfield, SessionError> {
        self.call(Cmd::Pieces).await
    }

    /// Sets the torrent's own rate limit ([`AddTorrent::rate_limit`]); it
    /// applies at once, and to waiting connections within a second.
    pub async fn set_rate_limit(&self, limit: RateLimit) -> Result<(), SessionError> {
        self.call(|tx| Cmd::SetRateLimit(limit, tx)).await
    }

    /// Opens file `index` for reading while the torrent downloads, with
    /// [`Settings::read_ahead`](crate::Settings::read_ahead).
    ///
    /// Fails with [`SessionError::NoMetadata`] for a magnet whose metadata
    /// has not arrived, [`SessionError::InvalidFileIndex`] for an index out
    /// of range or naming a pad file, and [`SessionError::TooManyReaders`]
    /// when the torrent has 16 open readers.
    pub async fn open_file(&self, index: usize) -> Result<FileReader, SessionError> {
        let read_ahead = self.inner.shared.settings.read_ahead;
        self.open_file_with(index, read_ahead).await
    }

    /// [`open_file`](Self::open_file) with its own read-ahead; fails with
    /// [`SessionError::InvalidSettings`] for a zero `time` or `bitrate`.
    pub async fn open_file_with(
        &self,
        index: usize,
        read_ahead: ReadAhead,
    ) -> Result<FileReader, SessionError> {
        let meta = self.metainfo().ok_or(SessionError::NoMetadata)?;
        let files = meta.info.files.len();
        let invalid = SessionError::InvalidFileIndex { index, files };
        if meta.info.files.get(index).is_none_or(|f| f.pad) {
            return Err(invalid);
        }
        read_ahead
            .validate()
            .map_err(SessionError::InvalidSettings)?;
        let file = meta.file_layout().file_range(index).ok_or(invalid)?;
        let link = Arc::new(ReaderLink::new(file.start, read_ahead));
        let shared = Arc::clone(&link);
        let id = self
            .call(|tx| Cmd::OpenReader {
                file: index,
                link: shared,
                tx,
            })
            .await??;
        let piece_len = meta.piece_layout().piece_len();
        Ok(FileReader::new(
            self.clone(),
            id,
            link,
            index,
            file,
            piece_len,
        ))
    }

    /// Moves the torrent's files below `path` (libtorrent's
    /// `move_storage`). Every verified piece is written first; reads wait
    /// while the files move and then continue from the new place. `mode`
    /// says what happens to files already at the target;
    /// [`MoveMode::KeepExisting`] rechecks the torrent afterwards. Returns
    /// once the move is done, with
    /// [`Event::StorageMoved`](crate::Event::StorageMoved) or
    /// [`Event::StorageMoveFailed`](crate::Event::StorageMoveFailed)
    /// ([`EventMask::STORAGE`](crate::EventMask::STORAGE)) emitted. A
    /// failed move puts back what it moved and the torrent keeps running
    /// from the old path. Moving to the current path does nothing. Before a
    /// magnet's metadata arrives only the save path changes.
    ///
    /// Fails with [`SessionError::Storage`] when the move fails (an
    /// [`io::ErrorKind::AlreadyExists`](std::io::ErrorKind::AlreadyExists)
    /// error for [`MoveMode::FailIfExists`] with a file at the target),
    /// [`SessionError::Unsupported`] for a custom storage that cannot move,
    /// and [`SessionError::Busy`] at once while the torrent checks its
    /// data or waits to ([`TorrentState::CheckingFiles`] or
    /// [`TorrentState::QueuedForChecking`]): the move would wait for the
    /// whole check. Ask again once the check is over (a
    /// [`StateChanged`](crate::Event::StateChanged) event, or
    /// [`TorrentFinished`](crate::Event::TorrentFinished)).
    ///
    /// While the files move, [`pause`](Self::pause),
    /// [`resume`](Self::resume), [`remove`](Self::remove),
    /// [`force_recheck`](Self::force_recheck),
    /// [`set_file_priorities`](Self::set_file_priorities),
    /// [`save_resume_data`](Self::save_resume_data), another
    /// `move_storage` or [`rename_file`](Self::rename_file), and the
    /// session's shutdown wait for it to finish (a copy across filesystems
    /// can take minutes); they then run in the order they were made. Past
    /// 64 such waiting commands a new one fails at once with
    /// [`SessionError::Busy`]. Other methods, reads included, are not held.
    ///
    /// A move across filesystems copies the files and deletes the
    /// originals; sparse regions of a file (pieces not downloaded yet) are
    /// allocated at the target, so it can take more disk space there.
    pub async fn move_storage(&self, path: PathBuf, mode: MoveMode) -> Result<(), SessionError> {
        self.call(|tx| Cmd::MoveStorage { path, mode, tx }).await?
    }

    /// Gives file `index` the path `path`, relative to the save path (not
    /// to the torrent's directory, as libtorrent), `/`-separated. Returns
    /// once the file is renamed, with
    /// [`Event::FileRenamed`](crate::Event::FileRenamed) or
    /// [`Event::FileRenameFailed`](crate::Event::FileRenameFailed)
    /// emitted; reads wait meanwhile, as for
    /// [`move_storage`](Self::move_storage).
    ///
    /// Fails with [`SessionError::InvalidPath`] for a path that is not a
    /// plain relative one (empty, `.`, `..` or empty components, or any
    /// name the torrent path sanitiser would change), that collides with
    /// another file (the same path ignoring case and Unicode normalisation,
    /// or one being a directory of the other), or that is the part file's
    /// ([`FsStorage::part_path`](crate::storage::FsStorage::part_path))
    /// or below it; [`SessionError::InvalidFileIndex`] for an index out of
    /// range or naming a pad file; [`SessionError::NoMetadata`] before a
    /// magnet's metadata; [`SessionError::Busy`] at once while the torrent
    /// checks its data or waits to, as for
    /// [`move_storage`](Self::move_storage); [`SessionError::Storage`]
    /// when the rename fails (a file not ours at the target is never
    /// overwritten).
    pub async fn rename_file(&self, index: usize, path: &str) -> Result<(), SessionError> {
        let meta = self.metainfo().ok_or(SessionError::NoMetadata)?;
        let files = meta.info.files.len();
        if meta.info.files.get(index).is_none_or(|f| f.pad) {
            return Err(SessionError::InvalidFileIndex { index, files });
        }
        let path = plain_rel_path(path)?;
        self.call(|tx| Cmd::RenameFile { index, path, tx }).await?
    }

    /// Adds the web seed (BEP 19) `url`, an `http://` or `https://` URL as
    /// in a `.torrent`'s `url-list`: a URL ending in `/` is the directory
    /// the torrent's name (and, for a multi-file torrent, its paths) are
    /// below. It is fetched from while the torrent is downloading and
    /// active (never while paused or queued), private torrents included,
    /// with [`Settings::proxy`](crate::Settings::proxy) applying as for
    /// peers (`proxy_peers`) and the download limits as for peers. Adding
    /// a URL already there does nothing, except that a retired one is
    /// taken back into use.
    ///
    /// Fails with [`SessionError::InvalidUrl`] for anything but an `http`
    /// or `https` URL of at most 2048 bytes, and with
    /// [`SessionError::TooManyWebSeeds`] when the torrent has
    /// [`MAX_WEB_SEEDS`](fbt_metainfo::MAX_WEB_SEEDS) (16).
    pub async fn add_web_seed(&self, url: String) -> Result<(), SessionError> {
        self.call(|tx| Cmd::AddWebSeed(url, tx)).await?
    }

    /// Removes the web seed `url`, cancelling its request in flight;
    /// nothing if there is none.
    pub async fn remove_web_seed(&self, url: &str) -> Result<(), SessionError> {
        let url = url.to_owned();
        self.call(|tx| Cmd::RemoveWebSeed(url, tx)).await
    }

    /// The torrent's web seeds, in the order added (the `.torrent`'s or
    /// magnet's first), retired ones included
    /// ([`TorrentStatus::num_web_seeds`] counts those in use).
    pub async fn web_seeds(&self) -> Result<Vec<String>, SessionError> {
        self.call(Cmd::WebSeeds).await
    }

    /// Every file of the torrent in metadata order, pad files included:
    /// its path (renamed paths applied), length, priority and the bytes of
    /// it inside verified pieces (0 for every file while the torrent checks
    /// its data, or while a v2 torrent fetches its piece layers). Fails
    /// with [`SessionError::NoMetadata`] before a magnet's metadata.
    pub async fn files(&self) -> Result<Vec<FileStatus>, SessionError> {
        self.call(Cmd::Files).await?
    }

    /// The torrent's connected peers (handshake done, not closed), in no
    /// particular order: address, client, transport, choke and interest
    /// state, rates, this connection's payload totals, the share of the
    /// pieces it has, and where we learnt of it. Connections still being
    /// dialled and web seeds are not listed. The client name is peer input,
    /// with control characters removed and at most 64 characters.
    pub async fn peers(&self) -> Result<Vec<PeerStatus>, SessionError> {
        self.call(Cmd::Peers).await
    }

    /// The torrent's trackers, one entry per (tracker, announced hash): a
    /// hybrid announces under its v1 hash and its truncated v2 hash, so
    /// each tracker is listed twice, in tier order then hash order. A hash
    /// the metadata revealed only later is not announced, so a hybrid
    /// added as a v1 magnet lists each tracker once. Trackers dropped as
    /// unusable (an unsupported scheme, an invalid URL, HTTPS without TLS)
    /// stay listed with their error. Empty for a torrent without trackers.
    pub async fn trackers(&self) -> Result<Vec<TrackerStatus>, SessionError> {
        self.call(Cmd::Trackers).await
    }

    /// Puts the torrent under the session's queue ([`Settings::queue`](crate::Settings::queue))
    /// or takes it out of it. Taken out, a queued torrent starts at once
    /// and the queue never stops it; put back, the queue may stop it at
    /// once. Returns once the queue has applied the change.
    pub async fn set_auto_managed(&self, auto_managed: bool) -> Result<(), SessionError> {
        let session = self.session()?;
        session.set_auto_managed(&self.inner.info_hashes, auto_managed);
        self.call(|tx| Cmd::SetAutoManaged(auto_managed, tx))
            .await?;
        session.queue_pass();
        self.send_unsent(&session).await?;
        self.call(Cmd::Sync).await
    }

    /// Moves the torrent to `position` in the session's queue (0 runs
    /// first; past the end, `usize::MAX` say, is the bottom). The torrents
    /// in between shift by one, and the queue starts and stops torrents
    /// for their new order. Returns once this torrent's
    /// [`TorrentStatus::queue_position`] shows the new place.
    pub async fn set_queue_position(&self, position: usize) -> Result<(), SessionError> {
        if self.inner.shared.is_shutdown() {
            return Err(SessionError::Shutdown);
        }
        let session = self.session()?;
        session.move_in_queue(&self.inner.info_hashes, position)?;
        self.send_unsent(&session).await?;
        self.call(Cmd::Sync).await
    }

    /// Sends, with a wait, the queue commands for this torrent that the
    /// last pass found no room for.
    async fn send_unsent(&self, session: &SessionInner) -> Result<(), SessionError> {
        for cmd in session.take_unsent_queue_cmds(&self.inner.info_hashes) {
            self.send(cmd).await?;
        }
        Ok(())
    }

    /// Sends `cmd`, waiting for room in the actor's queue.
    async fn send(&self, cmd: Cmd) -> Result<(), SessionError> {
        if self.inner.shared.is_shutdown() {
            return Err(SessionError::Shutdown);
        }
        self.inner.cmds.send(cmd).await.map_err(|_| self.gone())
    }

    /// The session, while this torrent is in it.
    fn session(&self) -> Result<Arc<SessionInner>, SessionError> {
        self.inner.session.upgrade().ok_or_else(|| self.gone())
    }

    /// Reads the latest status without copying it.
    pub(crate) fn with_status<R>(&self, f: impl FnOnce(&TorrentStatus) -> R) -> R {
        f(&self.inner.status.borrow())
    }

    /// Sends `cmd` without waiting; false if the queue is full or the
    /// actor is gone.
    pub(crate) fn try_cmd(&self, cmd: Cmd) -> bool {
        self.inner.cmds.try_send(cmd).is_ok()
    }

    /// Tests: the pieces open readers wait for, earliest deadline first,
    /// with the time left until each is due; empty once the torrent is gone.
    #[doc(hidden)]
    pub async fn debug_deadlines(&self) -> Vec<(u32, Duration)> {
        self.call(Cmd::DebugDeadlines).await.unwrap_or_default()
    }

    /// The torrent's command channel, for its readers.
    pub(crate) fn cmd_sender(&self) -> mpsc::Sender<Cmd> {
        self.inner.cmds.clone()
    }

    /// The error for a torrent whose actor is gone.
    pub(crate) fn gone(&self) -> SessionError {
        if self.inner.shared.is_shutdown() {
            SessionError::Shutdown
        } else {
            SessionError::TorrentNotFound
        }
    }

    async fn call<T>(
        &self,
        cmd: impl FnOnce(oneshot::Sender<T>) -> Cmd,
    ) -> Result<T, SessionError> {
        if self.inner.shared.is_shutdown() {
            return Err(SessionError::Shutdown);
        }
        let (tx, rx) = oneshot::channel();
        self.inner
            .cmds
            .send(cmd(tx))
            .await
            .map_err(|_| self.gone())?;
        rx.await.map_err(|_| self.gone())
    }

    /// Hands an accepted connection to the actor without waiting; false if
    /// its queue is full or it is gone. `generation` is the stack the
    /// connection was accepted on; the actor drops it if the session has
    /// moved on.
    pub(crate) fn offer_incoming(
        &self,
        stream: PeerStream,
        handshake: Handshake,
        addr: SocketAddr,
        generation: u64,
    ) -> bool {
        self.inner
            .cmds
            .try_send(Cmd::Incoming {
                stream: Box::new(stream),
                handshake,
                addr,
                generation,
            })
            .is_ok()
    }

    /// Hands discovered peers to the actor without waiting; false if its
    /// queue is full or it is gone.
    pub(crate) fn offer_found_peers(&self, source: PeerSource, peers: Vec<SocketAddr>) -> bool {
        self.inner
            .cmds
            .try_send(Cmd::FoundPeers(source, peers))
            .is_ok()
    }

    /// Tells the actor the IP filter changed; returns once it closed the
    /// peers the new filter blocks.
    pub(crate) async fn filter_changed(&self) -> Result<(), SessionError> {
        self.call(Cmd::FilterChanged).await
    }

    /// Tells the actor the session's network stack changed; returns once it
    /// closed the connections of older generations.
    pub(crate) async fn network_changed(
        &self,
        generation: u64,
        close_tcp: bool,
    ) -> Result<(), SessionError> {
        self.call(|tx| Cmd::NetworkChanged {
            generation,
            close_tcp,
            tx,
        })
        .await
    }

    /// Tells the actor the session's connection settings changed; returns
    /// once it closed the peers the new settings require.
    pub(crate) async fn connection_settings_changed(
        &self,
        keep: usize,
    ) -> Result<(), SessionError> {
        self.call(|tx| Cmd::ConnectionSettingsChanged { keep, tx })
            .await
    }

    /// Tells the actor the session's disk settings changed; returns once
    /// the torrent's dirty pieces are on disk.
    pub(crate) async fn disk_settings_changed(&self) -> Result<(), SessionError> {
        self.call(|tx| Cmd::DiskSettingsChanged { tx }).await
    }

    /// Tells the actor, without waiting, that stack `generation` is
    /// installed, so it re-announces. If its queue is full the command is
    /// sent from a task of its own, so the caller never waits.
    pub(crate) fn network_ready(&self, generation: u64) {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(cmd)) =
            self.inner.cmds.try_send(Cmd::NetworkReady(generation))
        {
            let cmds = self.inner.cmds.clone();
            tokio::spawn(async move {
                let _ = cmds.send(cmd).await;
            });
        }
    }

    /// Tells the actor, without waiting, that a ban was added elsewhere in
    /// the session. If its queue is full the command is sent from a task of
    /// its own, so the caller never waits and the ban still reaches it.
    pub(crate) fn bans_changed(&self) {
        if let Err(tokio::sync::mpsc::error::TrySendError::Full(cmd)) =
            self.inner.cmds.try_send(Cmd::BansChanged)
        {
            let cmds = self.inner.cmds.clone();
            tokio::spawn(async move {
                let _ = cmds.send(cmd).await;
            });
        }
    }

    /// The smart-ban trust points this torrent holds for the peer at
    /// `addr` (0 if it never sent a block). For tests.
    #[doc(hidden)]
    pub async fn peer_trust(&self, addr: SocketAddr) -> Result<i32, SessionError> {
        self.call(|tx| Cmd::PeerTrust(addr, tx)).await
    }

    /// How many BEP 52 piece layers the torrent holds now, those built from
    /// verified data included (0 before the metadata is known, or once the
    /// torrent is gone). [`metainfo`](Self::metainfo) keeps the layers
    /// known when it was first set. For tests.
    #[doc(hidden)]
    pub async fn piece_layers_known(&self) -> usize {
        self.call(Cmd::PieceLayersKnown).await.unwrap_or(0)
    }

    /// How many times this torrent's status tick has run; tests watch the
    /// difference over a window to see the tick rate (an idle torrent ticks
    /// every [`Settings::idle_status_interval`](crate::Settings::idle_status_interval)). For tests.
    #[doc(hidden)]
    pub async fn status_ticks(&self) -> u64 {
        self.call(Cmd::StatusTicks).await.unwrap_or(0)
    }

    /// The number of peers this torrent holds a slot for now (connected
    /// ones and connections still in their handshake, not the ones
    /// closing), read from the actor rather than a cached snapshot. The session asks for
    /// it when it splits the global limit between torrents.
    pub(crate) async fn peer_count(&self) -> usize {
        self.call(Cmd::PeerCount).await.unwrap_or(0)
    }

    /// Asks the actor to stop; the receiver completes once it has.
    pub(crate) async fn send_shutdown(&self) -> Option<oneshot::Receiver<()>> {
        let (tx, rx) = oneshot::channel();
        self.inner.cmds.send(Cmd::Shutdown(tx)).await.ok()?;
        Some(rx)
    }

    /// Asks the actor to stop and save; the receiver gets its resume data.
    pub(crate) async fn send_shutdown_save(
        &self,
    ) -> Option<oneshot::Receiver<Result<Vec<u8>, SessionError>>> {
        let (tx, rx) = oneshot::channel();
        self.inner.cmds.send(Cmd::ShutdownSave(tx)).await.ok()?;
        Some(rx)
    }
}

/// `path` split on `/` as a sanitised relative path, refused when
/// sanitising would change it.
fn plain_rel_path(path: &str) -> Result<RelPath, SessionError> {
    let invalid = || SessionError::InvalidPath(path.to_owned());
    let raw: Vec<&str> = path.split('/').collect();
    let rel = sanitize_path(raw.iter().map(|c| c.as_bytes())).map_err(|_| invalid())?;
    if rel
        .components()
        .iter()
        .map(String::as_str)
        .ne(raw.iter().copied())
    {
        return Err(invalid());
    }
    Ok(rel)
}

/// True if `a` and `b` are the same state, ignoring checking progress.
pub(crate) fn same_state(a: &TorrentState, b: &TorrentState) -> bool {
    std::mem::discriminant(a) == std::mem::discriminant(b)
}

/// The pieces that overlap file `index`'s byte range: a piece shared
/// with a neighbouring file counts. Empty for an empty file or an index
/// past the end.
pub(crate) fn file_pieces(meta: &Metainfo, index: usize) -> std::ops::Range<u32> {
    let layout = meta.piece_layout();
    let n = layout.num_pieces();
    let Some(range) = meta.file_layout().file_range(index) else {
        return 0..0;
    };
    if range.is_empty() || n == 0 {
        return 0..0;
    }
    let first = u32::try_from(range.start / u64::from(layout.piece_len())).unwrap_or(n);
    let end = range.end.saturating_sub(1) / u64::from(layout.piece_len()) + 1;
    let last = u32::try_from(end).map_or(n, |e| e.min(n));
    first..last
}

/// The pieces in order: one range per file marked in `in_order`, shared
/// pieces counted once.
pub(crate) fn in_order_ranges(
    meta: &Metainfo,
    in_order: Option<&Bitfield>,
) -> Vec<std::ops::Range<u32>> {
    let Some(b) = in_order else {
        return Vec::new();
    };
    (0..meta.info.files.len())
        .filter(|&i| b.get(i as u32))
        .map(|i| file_pieces(meta, i))
        .filter(|r| !r.is_empty())
        .collect()
}
