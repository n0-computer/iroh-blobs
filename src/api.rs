//! The user facing API of the store.
//!
//! This API is both for interacting with an in-process store and for interacting
//! with a remote store via rpc calls.
//!
//! The entry point for the api is the [`Store`] struct. There are several ways
//! to obtain a `Store` instance: it is available via [`Deref`]
//! from the different store implementations
//! (e.g. [`MemStore`](crate::store::mem::MemStore)
//! and [`FsStore`](crate::store::fs::FsStore)) as well as on the
//! [`BlobsProtocol`](crate::BlobsProtocol) iroh protocol handler.
//!
//! You can also [`connect`](Store::connect) to a remote store that is listening
//! to rpc requests.
use std::{io, ops::Deref};

use bao_tree::io::EncodeError;
use iroh::Endpoint;
use n0_error::{e, stack_error};
use proto::{RunGcRequest, ShutdownRequest, SyncDbRequest};
use ref_cast::RefCast;
use serde::{Deserialize, Serialize};
use tags::Tags;

pub mod blobs;
pub mod downloader;
pub mod proto;
pub mod remote;
pub mod tags;
use crate::{api::proto::WaitIdleRequest, provider::events::ProgressError};
pub use crate::{store::util::Tag, util::temp_tag::TempTag};

pub(crate) type ApiClient = irpc::Client<proto::Request>;

#[allow(missing_docs)]
#[non_exhaustive]
#[stack_error(derive, add_meta)]
pub enum RequestError {
    /// Request failed due to rpc error.
    #[error("rpc error: {source}")]
    Rpc { source: irpc::Error },
    /// Request failed due an actual error.
    #[error("inner error: {source}")]
    Inner {
        #[error(std_err)]
        source: Error,
    },
}

impl From<irpc::Error> for RequestError {
    fn from(value: irpc::Error) -> Self {
        e!(RequestError::Rpc, value)
    }
}

impl From<Error> for RequestError {
    fn from(value: Error) -> Self {
        e!(RequestError::Inner, value)
    }
}

impl From<io::Error> for RequestError {
    fn from(value: io::Error) -> Self {
        e!(RequestError::Inner, value.into())
    }
}

impl From<irpc::channel::mpsc::RecvError> for RequestError {
    fn from(value: irpc::channel::mpsc::RecvError) -> Self {
        e!(RequestError::Rpc, value.into())
    }
}

pub type RequestResult<T> = std::result::Result<T, RequestError>;

#[allow(missing_docs)]
#[non_exhaustive]
#[stack_error(derive, add_meta, from_sources)]
pub enum ExportBaoError {
    #[error("send error")]
    Send { source: irpc::channel::SendError },
    #[error("mpsc recv e api.acp.pro-channelsrror")]
    MpscRecv {
        source: irpc::channel::mpsc::RecvError,
    },
    #[error("oneshot recv error")]
    OneshotRecv {
        source: irpc::channel::oneshot::RecvError,
    },
    #[error("request error")]
    Request { source: irpc::RequestError },
    #[error("io error")]
    ExportBaoIo {
        #[error(std_err)]
        source: io::Error,
    },
    #[error("encode error")]
    ExportBaoInner {
        #[error(std_err)]
        source: bao_tree::io::EncodeError,
    },
    #[error("client error")]
    ClientError { source: ProgressError },
}

impl From<ExportBaoError> for Error {
    fn from(e: ExportBaoError) -> Self {
        match e {
            ExportBaoError::Send { source, .. } => Self::Io(source.into()),
            ExportBaoError::MpscRecv { source, .. } => Self::Io(source.into()),
            ExportBaoError::OneshotRecv { source, .. } => Self::Io(source.into()),
            ExportBaoError::Request { source, .. } => Self::Io(source.into()),
            ExportBaoError::ExportBaoIo { source, .. } => Self::Io(source),
            ExportBaoError::ExportBaoInner { source, .. } => Self::Io(source.into()),
            ExportBaoError::ClientError { source, .. } => Self::Io(source.into()),
        }
    }
}

impl From<irpc::Error> for ExportBaoError {
    fn from(e: irpc::Error) -> Self {
        match e {
            irpc::Error::MpscRecv { source: e, .. } => e!(ExportBaoError::MpscRecv, e),
            irpc::Error::OneshotRecv { source: e, .. } => e!(ExportBaoError::OneshotRecv, e),
            irpc::Error::Send { source: e, .. } => e!(ExportBaoError::Send, e),
            irpc::Error::Request { source: e, .. } => e!(ExportBaoError::Request, e),
            // `irpc::Error` is non-exhaustive.
            e => e!(ExportBaoError::ExportBaoIo, e.into()),
        }
    }
}

pub type ExportBaoResult<T> = std::result::Result<T, ExportBaoError>;

#[derive(Serialize, Deserialize)]
#[stack_error(derive, std_sources, from_sources)]
pub enum Error {
    #[serde(with = "crate::util::serde::io_error_serde")]
    Io(#[error(source)] io::Error),
}

impl Error {
    pub fn io(
        kind: io::ErrorKind,
        msg: impl Into<Box<dyn std::error::Error + Send + Sync>>,
    ) -> Self {
        Self::Io(io::Error::new(kind, msg.into()))
    }

    pub fn other<E>(msg: E) -> Self
    where
        E: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        Self::Io(io::Error::other(msg.into()))
    }
}

impl From<irpc::Error> for Error {
    fn from(e: irpc::Error) -> Self {
        Self::Io(e.into())
    }
}

impl From<RequestError> for Error {
    fn from(e: RequestError) -> Self {
        match e {
            RequestError::Rpc { source, .. } => Self::Io(source.into()),
            RequestError::Inner { source, .. } => source,
        }
    }
}

impl From<irpc::channel::mpsc::RecvError> for Error {
    fn from(e: irpc::channel::mpsc::RecvError) -> Self {
        Self::Io(e.into())
    }
}

impl From<irpc::RequestError> for Error {
    fn from(e: irpc::RequestError) -> Self {
        Self::Io(e.into())
    }
}

impl From<irpc::channel::SendError> for Error {
    fn from(e: irpc::channel::SendError) -> Self {
        Self::Io(e.into())
    }
}

impl From<EncodeError> for Error {
    fn from(value: EncodeError) -> Self {
        match value {
            EncodeError::Io(cause) => Self::Io(cause),
            _ => Self::Io(io::Error::other(value)),
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// The main entry point for the store API.
#[derive(Debug, Clone, ref_cast::RefCast)]
#[repr(transparent)]
pub struct Store {
    client: ApiClient,
}

impl Deref for Store {
    type Target = blobs::Blobs;

    fn deref(&self) -> &Self::Target {
        blobs::Blobs::ref_from_sender(&self.client)
    }
}

impl Store {
    /// The tags API.
    pub fn tags(&self) -> &Tags {
        Tags::ref_from_sender(&self.client)
    }

    /// The blobs API.
    pub fn blobs(&self) -> &blobs::Blobs {
        blobs::Blobs::ref_from_sender(&self.client)
    }

    /// API for getting blobs from a *single* remote node.
    pub fn remote(&self) -> &remote::Remote {
        remote::Remote::ref_from_sender(&self.client)
    }

    /// Create a downloader for more complex downloads.
    ///
    /// Unlike the other APIs, this creates an object that has internal state,
    /// so don't create it ad hoc but store it somewhere if you need it multiple
    /// times.
    pub fn downloader(&self, endpoint: &Endpoint) -> downloader::Downloader {
        downloader::Downloader::new(self, endpoint)
    }

    /// Connect to a remote store as a rpc client.
    #[cfg(feature = "rpc")]
    #[cfg_attr(iroh_blobs_docsrs, doc(cfg(feature = "rpc")))]
    pub fn connect(endpoint: noq::Endpoint, addr: std::net::SocketAddr) -> Self {
        let sender = irpc::Client::noq(endpoint, addr);
        Store::from_client(sender)
    }

    /// Listen on a noq endpoint for incoming rpc connections.
    #[cfg(feature = "rpc")]
    #[cfg_attr(iroh_blobs_docsrs, doc(cfg(feature = "rpc")))]
    pub async fn listen(self, endpoint: noq::Endpoint) {
        use self::proto::Request;
        let local = self.client.as_local().unwrap().clone();
        irpc::noq::listen::<Request>(endpoint, local).await
    }

    pub async fn sync_db(&self) -> RequestResult<()> {
        let msg = SyncDbRequest;
        self.client.rpc(msg).await??;
        Ok(())
    }

    pub async fn shutdown(&self) -> irpc::Result<()> {
        let msg = ShutdownRequest;
        self.client.rpc(msg).await?;
        Ok(())
    }

    /// Runs garbage collection now and waits for it to finish.
    ///
    /// Returns once a GC run that started after this call has marked and swept.
    /// Every blob that no tag, temp tag or protect callback reached at the time
    /// of the call is then deleted. A run in progress does not count, because
    /// it may have read the tags before your changes. If a run is in progress,
    /// the call waits for the next run, which starts when the current one ends.
    /// Concurrent calls share a run.
    ///
    /// GC also runs on its own every [`GcConfig::interval`], and the interval
    /// starts again after each run. Call this when you need the space back at
    /// once, for example after a cache dropped tags to stay below its limit.
    /// Each run marks and sweeps the whole store, and tag changes wait while it
    /// runs.
    ///
    /// # Errors
    ///
    /// Returns an error of kind [`io::ErrorKind::Unsupported`], and starts no
    /// run, if the store has no GC. Also returns an error if the run fails, if
    /// the protect callback aborts it, or if the store shuts down before it
    /// ends. After a failed run GC stops, and every later call fails. An
    /// aborted run does not stop GC.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use iroh_blobs::store::{
    ///     mem::{MemStore, Options},
    ///     GcConfig,
    /// };
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> n0_error::Result<()> {
    /// let store = MemStore::new_with_opts(Options {
    ///     gc_config: Some(GcConfig {
    ///         interval: Duration::from_secs(300),
    ///         add_protected: None,
    ///     }),
    /// });
    /// let tag = store.add_slice(b"hello").with_named_tag("greeting").await?;
    /// store.tags().delete("greeting").await?;
    /// store.run_gc().await?;
    /// assert!(!store.has(tag.hash).await?);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`GcConfig::interval`]: crate::store::GcConfig::interval
    pub async fn run_gc(&self) -> RequestResult<()> {
        self.client.rpc(RunGcRequest).await??;
        Ok(())
    }

    /// Waits for the store to become completely idle.
    ///
    /// This is mostly useful for tests, where you want to check that e.g. the
    /// store has written all data to disk.
    ///
    /// Note that a store is not guaranteed to become idle, if it is being
    /// interacted with concurrently. So this might wait forever.
    ///
    /// Also note that once you get the callback, the store is not guaranteed to
    /// still be idle. All this tells you that there was a point in time where
    /// the store was idle between the call and the response.
    pub async fn wait_idle(&self) -> irpc::Result<()> {
        let msg = WaitIdleRequest;
        self.client.rpc(msg).await?;
        Ok(())
    }

    /// Create a store from a client for the store protocol.
    ///
    /// This is how you back a [`Store`] with your own implementation: run an
    /// actor that handles [`proto::Command`]s, and pass the sender of its
    /// channel, or any other client for the protocol.
    ///
    /// The actor only has to handle the commands that are actually used. To
    /// serve data with [`crate::BlobsProtocol`], those are:
    ///
    /// - `ExportBao`, for get and get-many requests, and to read hash sequences,
    /// - `Observe`, for observe requests,
    /// - `ImportBao`, for push requests.
    ///
    /// Answer the other commands with an error, or drop them where they have
    /// no error channel, which the caller sees as a closed channel. The client
    /// answers reads of [`crate::Hash::EMPTY`] itself, so the actor never sees
    /// them.
    ///
    /// The client can also be a remote one, but [`Store::connect`] is the usual
    /// way to use a remote store.
    ///
    /// # Example
    ///
    /// ```
    /// use iroh_blobs::api::{proto::Command, Store};
    ///
    /// # async fn example() {
    /// let (tx, mut rx) = tokio::sync::mpsc::channel::<Command>(32);
    /// tokio::spawn(async move {
    ///     while let Some(cmd) = rx.recv().await {
    ///         match cmd {
    ///             // answer the commands this store supports, here none
    ///             _ => {}
    ///         }
    ///     }
    /// });
    /// let store = Store::from_client(tx);
    /// # }
    /// ```
    pub fn from_client(client: impl Into<irpc::Client<proto::Request>>) -> Self {
        Self {
            client: client.into(),
        }
    }

    pub(crate) fn ref_from_sender(client: &ApiClient) -> &Self {
        Self::ref_cast(client)
    }

    #[cfg(test)]
    pub(crate) fn client(&self) -> &ApiClient {
        &self.client
    }
}
