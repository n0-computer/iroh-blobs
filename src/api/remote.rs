//! API for downloading blobs from a single remote node.
//!
//! The entry point is the [`Remote`] struct.
use std::{
    collections::BTreeMap,
    future::{Future, IntoFuture},
    num::NonZeroU64,
    sync::Arc,
};

use bao_tree::{
    io::{round_up_to_chunks, BaoContentItem, Leaf},
    ChunkNum, ChunkRanges,
};
use genawaiter::sync::{Co, Gen};
use iroh::endpoint::Connection;
use irpc::util::{AsyncReadVarintExt, WriteVarintExt};
use n0_error::{e, stack_error, AnyError, Result, StdResultExt};
use n0_future::{io, Stream, StreamExt};
use range_collections::{range_set::RangeSetRange, RangeSet2};
use ref_cast::RefCast;
use tracing::{debug, trace};

use super::{
    blobs::{Bitfield, ExportBaoOptions},
    proto::ExportRangesItem,
};
use crate::{
    api::{self, blobs::WriteProgress, ApiClient, Store},
    get::{
        fsm::{
            AtBlobHeader, AtConnected, AtEndBlob, BlobContentNext, ConnectedNext, DecodeError,
            EndBlobNext, InitialNextError,
        },
        GetError, GetResult, Stats, StreamPair,
    },
    hashseq::{HashSeq, HashSeqIter, LazyHashSeq, LazyHashSeqError},
    protocol::{
        ChunkRangesSeq, GetManyRequest, GetRequest, ObserveItem, ObserveRequest, PushRequest,
        Request, RequestType, MAX_MESSAGE_SIZE,
    },
    provider::events::{ClientResult, ProgressError},
    store::IROH_BLOCK_SIZE,
    util::{
        sink::{Drain, Sink, TokioMpscSenderSink},
        RecvStream, SendStream,
    },
    Hash, HashAndFormat,
};

/// API to compute request and to download from remote nodes.
///
/// Usually you want to first find out what, if any, data you have locally.
/// This can be done using [`Remote::local`], which inspects the local store
/// and returns a [`LocalInfo`].
///
/// From this you can compute various values such as the number of locally present
/// bytes. You can also compute a request to get the missing data using [`LocalInfo::missing`].
///
/// Once you have a request, you can execute it using [`Remote::execute_get`].
/// Executing a request will store to the local store, but otherwise does not take
/// the available data into account.
///
/// If you are not interested in the details and just want your data, you can use
/// [`Remote::fetch`]. This will internally do the dance described above.
///
/// To read byte ranges of a blob while its missing chunks arrive, use
/// [`Remote::fetch_ranges`].
#[derive(Debug, Clone, RefCast)]
#[repr(transparent)]
pub struct Remote {
    client: ApiClient,
}

#[derive(Debug)]
pub enum GetProgressItem {
    /// Progress on the payload bytes read.
    Progress(u64),
    /// The request was completed.
    Done(Stats),
    /// The request was closed, but not completed.
    Error(GetError),
}

impl From<GetResult<Stats>> for GetProgressItem {
    fn from(res: GetResult<Stats>) -> Self {
        match res {
            Ok(stats) => GetProgressItem::Done(stats),
            Err(e) => GetProgressItem::Error(e),
        }
    }
}

impl TryFrom<GetProgressItem> for GetResult<Stats> {
    type Error = &'static str;

    fn try_from(item: GetProgressItem) -> Result<Self, Self::Error> {
        match item {
            GetProgressItem::Done(stats) => Ok(Ok(stats)),
            GetProgressItem::Error(e) => Ok(Err(e)),
            GetProgressItem::Progress(_) => Err("not a final item"),
        }
    }
}

pub struct GetProgress {
    rx: tokio::sync::mpsc::Receiver<GetProgressItem>,
    fut: n0_future::boxed::BoxFuture<()>,
}

impl IntoFuture for GetProgress {
    type Output = GetResult<Stats>;
    type IntoFuture = n0_future::boxed::BoxFuture<Self::Output>;

    fn into_future(self) -> n0_future::boxed::BoxFuture<Self::Output> {
        Box::pin(self.complete())
    }
}

impl GetProgress {
    pub fn stream(self) -> impl Stream<Item = GetProgressItem> {
        into_stream(self.rx, self.fut)
    }

    pub async fn complete(self) -> GetResult<Stats> {
        just_result(self.stream()).await.unwrap_or_else(|| {
            Err(e!(
                GetError::LocalFailure,
                n0_error::anyerr!("stream closed without result")
            ))
        })
    }
}

/// An item of the stream that [`Remote::fetch_ranges`] returns.
#[derive(Debug)]
#[non_exhaustive]
pub enum FetchRangesItem {
    /// Verified data of the requested ranges, in ascending offset order.
    Data(Leaf),
    /// All requested data, clipped to the size of the blob, was sent.
    ///
    /// The stats are those of the download. They are the default if the store
    /// had all requested data. This is the last item.
    Done(Stats),
    /// The fetch failed. This is the last item.
    Error(GetError),
}

#[derive(Debug)]
pub enum PushProgressItem {
    /// Progress on the payload bytes read.
    Progress(u64),
    /// The request was completed.
    Done(Stats),
    /// The request was closed, but not completed.
    Error(AnyError),
}

impl From<Result<Stats>> for PushProgressItem {
    fn from(res: Result<Stats>) -> Self {
        match res {
            Ok(stats) => Self::Done(stats),
            Err(e) => Self::Error(e),
        }
    }
}

impl TryFrom<PushProgressItem> for Result<Stats> {
    type Error = &'static str;

    fn try_from(item: PushProgressItem) -> Result<Self, Self::Error> {
        match item {
            PushProgressItem::Done(stats) => Ok(Ok(stats)),
            PushProgressItem::Error(e) => Ok(Err(e)),
            PushProgressItem::Progress(_) => Err("not a final item"),
        }
    }
}

pub struct PushProgress {
    rx: tokio::sync::mpsc::Receiver<PushProgressItem>,
    fut: n0_future::boxed::BoxFuture<()>,
}

impl IntoFuture for PushProgress {
    type Output = Result<Stats>;
    type IntoFuture = n0_future::boxed::BoxFuture<Self::Output>;

    fn into_future(self) -> n0_future::boxed::BoxFuture<Self::Output> {
        Box::pin(self.complete())
    }
}

impl PushProgress {
    pub fn stream(self) -> impl Stream<Item = PushProgressItem> {
        into_stream(self.rx, self.fut)
    }

    pub async fn complete(self) -> Result<Stats> {
        just_result(self.stream())
            .await
            .unwrap_or_else(|| Err(n0_error::anyerr!("stream closed without result")))
    }
}

async fn just_result<S, R>(stream: S) -> Option<R>
where
    S: Stream<Item: std::fmt::Debug>,
    R: TryFrom<S::Item>,
{
    tokio::pin!(stream);
    while let Some(item) = stream.next().await {
        if let Ok(res) = R::try_from(item) {
            return Some(res);
        }
    }
    None
}

fn into_stream<T, F>(mut rx: tokio::sync::mpsc::Receiver<T>, fut: F) -> impl Stream<Item = T>
where
    F: Future,
{
    Gen::new(move |co| async move {
        tokio::pin!(fut);
        loop {
            tokio::select! {
                biased;
                item = rx.recv() => {
                    if let Some(item) = item {
                        co.yield_(item).await;
                    } else {
                        break;
                    }
                }
                _ = &mut fut => {
                    break;
                }
            }
        }
        while let Some(item) = rx.recv().await {
            co.yield_(item).await;
        }
    })
}

/// Local info for a blob or hash sequence.
///
/// This can be used to get the amount of missing data, and to construct a
/// request to get the missing data.
#[derive(Debug)]
pub struct LocalInfo {
    /// The hash for which this is the local info
    request: Arc<GetRequest>,
    /// The bitfield for the root hash
    bitfield: Bitfield,
    /// Optional - the hash sequence info if this was a request for a hash sequence
    children: Option<NonRawLocalInfo>,
}

impl LocalInfo {
    /// The number of bytes we have locally
    pub fn local_bytes(&self) -> u64 {
        let Some(root_requested) = self.requested_root_ranges() else {
            // empty request requests 0 bytes
            return 0;
        };
        let mut local = self.bitfield.clone();
        local.ranges.intersection_with(root_requested);
        let mut res = local.total_bytes();
        if let Some(children) = &self.children {
            let Some(max_local_index) = children.hash_seq.keys().next_back() else {
                // no children
                return res;
            };
            for (offset, ranges) in self.request.ranges.iter_non_empty_infinite() {
                if offset == 0 {
                    // skip the root hash
                    continue;
                }
                let child = offset - 1;
                if child > *max_local_index {
                    // we are done
                    break;
                }
                let Some(hash) = children.hash_seq.get(&child) else {
                    continue;
                };
                let bitfield = &children.bitfields[hash];
                let mut local = bitfield.clone();
                local.ranges.intersection_with(ranges);
                res += local.total_bytes();
            }
        }
        res
    }

    /// Number of children in this hash sequence
    pub fn children(&self) -> Option<u64> {
        if self.children.is_some() {
            self.bitfield.validated_size().map(|x| x / 32)
        } else {
            Some(0)
        }
    }

    /// The requested root ranges.
    ///
    /// This will return None if the request is empty, and an empty CHunkRanges
    /// if no ranges were requested for the root hash.
    fn requested_root_ranges(&self) -> Option<&ChunkRanges> {
        self.request.ranges.iter().next()
    }

    /// True if the data is complete.
    ///
    /// For a blob, this is true if the blob is complete.
    /// For a hash sequence, this is true if the hash sequence is complete and
    /// all its children are complete.
    pub fn is_complete(&self) -> bool {
        let Some(root_requested) = self.requested_root_ranges() else {
            // empty request is complete
            return true;
        };
        if !self.bitfield.ranges.is_superset(root_requested) {
            return false;
        }
        if let Some(children) = self.children.as_ref() {
            let iter = self.request.ranges.iter_non_empty_infinite();
            let max_child = self.bitfield.validated_size().map(|x| x / 32);
            for (offset, range) in iter {
                if offset == 0 {
                    // skip the root hash
                    continue;
                }
                let child = offset - 1;
                if let Some(hash) = children.hash_seq.get(&child) {
                    let bitfield = &children.bitfields[hash];
                    if !bitfield.ranges.is_superset(range) {
                        // we don't have the requested ranges
                        return false;
                    }
                } else {
                    if let Some(max_child) = max_child {
                        if child >= max_child {
                            // reading after the end of the request
                            return true;
                        }
                    }
                    return false;
                }
            }
        }
        true
    }

    /// A request to get the missing data to complete this request
    pub fn missing(&self) -> GetRequest {
        let Some(root_requested) = self.requested_root_ranges() else {
            // empty request is complete
            return GetRequest::new(self.request.hash, ChunkRangesSeq::empty());
        };
        let mut builder = GetRequest::builder().root(root_requested - &self.bitfield.ranges);

        let Some(children) = self.children.as_ref() else {
            return builder.build(self.request.hash);
        };
        let mut iter = self.request.ranges.iter_non_empty_infinite();
        let max_local = children
            .hash_seq
            .keys()
            .next_back()
            .map(|x| *x + 1)
            .unwrap_or_default();
        let max_offset = self.bitfield.validated_size().map(|x| x / 32);
        for (offset, requested) in iter.by_ref() {
            if offset == 0 {
                // skip the root hash
                continue;
            }
            let child = offset - 1;
            let missing = match children.hash_seq.get(&child) {
                Some(hash) => requested.difference(&children.bitfields[hash].ranges),
                None => requested.clone(),
            };
            builder = builder.child(child, missing);
            if offset >= max_local {
                // we can't do anything clever anymore
                break;
            }
        }
        loop {
            let Some((offset, requested)) = iter.next() else {
                return builder.build(self.request.hash);
            };
            if offset == 0 {
                // skip the root hash
                continue;
            }
            let child = offset - 1;
            if let Some(max_offset) = &max_offset {
                if child >= *max_offset {
                    return builder.build(self.request.hash);
                }
                builder = builder.child(child, requested.clone());
            } else {
                builder = builder.child(child, requested.clone());
                if iter.is_at_end() {
                    if iter.next().is_none() {
                        return builder.build(self.request.hash);
                    } else {
                        return builder.build_open(self.request.hash);
                    }
                }
            }
        }
    }
}

#[derive(Debug)]
struct NonRawLocalInfo {
    /// the available and relevant part of the hash sequence
    hash_seq: BTreeMap<u64, Hash>,
    /// For each hash relevant to the request, the local bitfield and the ranges
    /// that were requested.
    bitfields: BTreeMap<Hash, Bitfield>,
}

// fn iter_without_gaps<'a, T: Copy + 'a>(
//     iter: impl IntoIterator<Item = &'a (u64, T)> + 'a,
// ) -> impl Iterator<Item = (u64, Option<T>)> + 'a {
//     let mut prev = 0;
//     iter.into_iter().flat_map(move |(i, hash)| {
//         let start = prev + 1;
//         let curr = *i;
//         prev = *i;
//         (start..curr)
//             .map(|i| (i, None))
//             .chain(std::iter::once((curr, Some(*hash))))
//     })
// }

impl Remote {
    pub(crate) fn ref_from_sender(sender: &ApiClient) -> &Self {
        Self::ref_cast(sender)
    }

    fn store(&self) -> &Store {
        Store::ref_from_sender(&self.client)
    }

    pub async fn local_for_request(
        &self,
        request: impl Into<Arc<GetRequest>>,
    ) -> Result<LocalInfo> {
        let request = request.into();
        let root = request.hash;
        let bitfield = self.store().observe(root).await?;
        let children = if !request.ranges.is_blob() {
            let opts = ExportBaoOptions {
                hash: root,
                ranges: bitfield.ranges.clone(),
            };
            let bao = self.store().export_bao_with_opts(opts, 32);
            let mut by_index = BTreeMap::new();
            let mut stream = bao.hashes_with_index();
            while let Some(item) = stream.next().await {
                if let Ok((index, hash)) = item {
                    by_index.insert(index, hash);
                }
            }
            let mut bitfields = BTreeMap::new();
            let mut hash_seq = BTreeMap::new();
            let max = by_index.last_key_value().map(|(k, _)| *k + 1).unwrap_or(0);
            for (index, _) in request.ranges.iter_non_empty_infinite() {
                if index == 0 {
                    // skip the root hash
                    continue;
                }
                let child = index - 1;
                if child > max {
                    // we are done
                    break;
                }
                let Some(hash) = by_index.get(&child) else {
                    // we don't have the hash, so we can't store the bitfield
                    continue;
                };
                let bitfield = self.store().observe(*hash).await?;
                bitfields.insert(*hash, bitfield);
                hash_seq.insert(child, *hash);
            }
            Some(NonRawLocalInfo {
                hash_seq,
                bitfields,
            })
        } else {
            None
        };
        Ok(LocalInfo {
            request: request.clone(),
            bitfield,
            children,
        })
    }

    /// Get the local info for a given blob or hash sequence, at the present time.
    pub async fn local(&self, content: impl Into<HashAndFormat>) -> Result<LocalInfo> {
        let request = GetRequest::from(content.into());
        self.local_for_request(request).await
    }

    pub fn fetch(
        &self,
        sp: impl GetStreamPair + 'static,
        content: impl Into<HashAndFormat>,
    ) -> GetProgress {
        let content = content.into();
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let tx2 = tx.clone();
        let sink = TokioMpscSenderSink(tx).with_map(GetProgressItem::Progress);
        let this = self.clone();
        let fut = async move {
            let res = this.fetch_sink(sp, content, sink).await.into();
            tx2.send(res).await.ok();
        };
        GetProgress {
            rx,
            fut: Box::pin(fut),
        }
    }

    /// Get a blob or hash sequence from the given connection, taking the locally available
    /// ranges into account.
    ///
    /// You can provide a progress channel to get updates on the download progress. This progress
    /// is the aggregated number of downloaded payload bytes in the request.
    ///
    /// This will return the stats of the download.
    pub(crate) async fn fetch_sink(
        &self,
        sp: impl GetStreamPair,
        content: impl Into<HashAndFormat>,
        progress: impl Sink<u64, Error = irpc::channel::SendError>,
    ) -> GetResult<Stats> {
        let content = content.into();
        let local = self
            .local(content)
            .await
            .map_err(|e| e!(GetError::LocalFailure, e))?;
        if local.is_complete() {
            return Ok(Default::default());
        }
        let request = local.missing();
        let stats = self.execute_get_sink(sp, request, progress).await?;
        Ok(stats)
    }

    /// Returns byte ranges of a blob, and fetches the chunks that the store lacks.
    ///
    /// The stream yields the data of `ranges`, clipped to the size of the
    /// blob, as [`FetchRangesItem::Data`] in ascending offset order. It ends
    /// with [`FetchRangesItem::Done`] after the last data, or with
    /// [`FetchRangesItem::Error`].
    ///
    /// Data that the store has comes from the store. Only the missing chunks
    /// are requested over `conn`, and `conn` is opened only if a chunk is
    /// missing. Each fetched leaf is verified and passed to the store's import
    /// before the stream yields it, without a wait for the rest of the request.
    ///
    /// A temp tag protects the blob from garbage collection until the stream
    /// ends. Dropping the stream stops the download. The store still imports
    /// every leaf that the stream yielded, but only a tag of your own keeps it
    /// there after the stream ends.
    ///
    /// The download proceeds as the stream is polled, so a slow reader slows
    /// the provider. There is no timeout. To detect a provider that stalls,
    /// wrap each call to `next` in a timeout and drop the stream when it
    /// expires.
    ///
    /// If `hash` is a hash sequence, this fetches only the sequence blob, not
    /// its children.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use iroh::endpoint::Connection;
    /// use iroh_blobs::{
    ///     api::{remote::FetchRangesItem, Store},
    ///     Hash,
    /// };
    /// use n0_future::StreamExt;
    ///
    /// # async fn example(store: Store, conn: Connection, hash: Hash) -> n0_error::Result<()> {
    /// let mut items = store.remote().fetch_ranges(conn, hash, 1000..5000);
    /// let mut data = Vec::new();
    /// while let Some(item) = items.next().await {
    ///     match item {
    ///         FetchRangesItem::Data(leaf) => data.extend_from_slice(&leaf.data),
    ///         FetchRangesItem::Done(_stats) => break,
    ///         FetchRangesItem::Error(cause) => return Err(cause.into()),
    ///         _ => {}
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn fetch_ranges(
        &self,
        conn: impl GetStreamPair,
        hash: impl Into<Hash>,
        ranges: impl Into<RangeSet2<u64>>,
    ) -> impl Stream<Item = FetchRangesItem> + Send + 'static {
        let this = self.clone();
        let hash = hash.into();
        let ranges = ranges.into();
        Gen::new(move |co| async move {
            let item = match this.fetch_ranges_impl(conn, hash, &ranges, &co).await {
                Ok(stats) => FetchRangesItem::Done(stats),
                Err(cause) => FetchRangesItem::Error(cause),
            };
            co.yield_(item).await;
        })
    }

    async fn fetch_ranges_impl(
        &self,
        conn: impl GetStreamPair,
        hash: Hash,
        ranges: &RangeSet2<u64>,
        co: &Co<FetchRangesItem>,
    ) -> GetResult<Stats> {
        if hash == Hash::EMPTY || ranges.is_empty() {
            return Ok(Stats::default());
        }
        let store = self.store();
        // Protect the blob before reading its bitfield, so the chunks the
        // bitfield lists stay until the stream ends.
        let _tag = store
            .tags()
            .temp_tag(HashAndFormat::raw(hash))
            .await
            .map_err(|e| e!(GetError::LocalFailure, e.into()))?;
        let bitfield = store
            .observe(hash)
            .await
            .map_err(|e| e!(GetError::LocalFailure, e.into()))?;
        let missing = round_up_to_chunks(ranges) - &bitfield.ranges;
        let mut output = RangesOutput {
            store,
            hash,
            ranges,
            sent: 0,
            co,
        };
        let Some(first_missing) = missing.boundaries().first().copied() else {
            output.send_stored_rest().await?;
            return Ok(Stats::default());
        };
        // Stored data comes first, so a slow or failed dial cannot hold it back.
        output.send_stored_until(first_missing.to_bytes()).await?;
        debug!(%hash, ?missing, "fetching missing chunks");
        let conn = conn
            .open_stream_pair()
            .await
            .map_err(|e| e!(InitialNextError::Open, e))?;
        let request = GetRequest::blob_ranges(hash, missing);
        let connected =
            AtConnected::new(conn.t0, conn.recv, conn.send, request, Default::default());
        let next = connected
            .next()
            .await
            .map_err(|e| e!(GetError::ConnectedNext, e))?;
        let closing = match next {
            ConnectedNext::StartRoot(root) => {
                let end =
                    get_blob_ranges_impl(root.next(), hash, store, Drain, &mut output).await?;
                match end.next() {
                    EndBlobNext::Closing(closing) => closing,
                    EndBlobNext::MoreChildren(child) => child.finish(),
                }
            }
            // The request has only root ranges, so the response starts with
            // the root and has no children.
            ConnectedNext::StartChild(child) => child.finish(),
            ConnectedNext::Closing(closing) => closing,
        };
        // The import has finished, so the stored tail is complete. Send it
        // before the provider closes, which can fail or take a while.
        output.send_stored_rest().await?;
        let stats = closing
            .next()
            .await
            .map_err(|e| e!(GetError::AtClosingNext, e))?;
        Ok(stats)
    }

    pub fn observe(
        &self,
        conn: Connection,
        request: ObserveRequest,
    ) -> impl Stream<Item = io::Result<Bitfield>> + 'static {
        Gen::new(|co| async move {
            if let Err(cause) = Self::observe_impl(conn, request, &co).await {
                co.yield_(Err(cause)).await
            }
        })
    }

    async fn observe_impl(
        conn: Connection,
        request: ObserveRequest,
        co: &Co<io::Result<Bitfield>>,
    ) -> io::Result<()> {
        let hash = request.hash;
        debug!(%hash, "observing");
        let (mut send, mut recv) = conn.open_bi().await?;
        // write the request. Unlike for reading, we can just serialize it sync using postcard.
        write_observe_request(request, &mut send).await?;
        send.finish()?;
        loop {
            let msg = recv
                .read_length_prefixed::<ObserveItem>(MAX_MESSAGE_SIZE)
                .await?;
            co.yield_(Ok(Bitfield::from(&msg))).await;
        }
    }

    pub fn execute_push(&self, conn: Connection, request: PushRequest) -> PushProgress {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let tx2 = tx.clone();
        let sink = TokioMpscSenderSink(tx).with_map(PushProgressItem::Progress);
        let this = self.clone();
        let fut = async move {
            let res = this.execute_push_sink(conn, request, sink).await.into();
            tx2.send(res).await.ok();
        };
        PushProgress {
            rx,
            fut: Box::pin(fut),
        }
    }

    /// Push the given blob or hash sequence to a remote node.
    ///
    /// Note that many nodes will reject push requests. Also, this is an experimental feature for now.
    pub(crate) async fn execute_push_sink(
        &self,
        conn: Connection,
        request: PushRequest,
        progress: impl Sink<u64, Error = irpc::channel::SendError>,
    ) -> Result<Stats> {
        let hash = request.hash;
        debug!(%hash, "pushing");
        let (mut send, mut recv) = conn.open_bi().await.anyerr()?;
        let mut context = StreamContext {
            payload_bytes_sent: 0,
            sender: progress,
        };
        // write the request. Unlike for reading, we can just serialize it sync using postcard.
        let request = write_push_request(request, &mut send).await?;
        let mut request_ranges = request.ranges.iter_infinite();
        let root = request.hash;
        let root_ranges = request_ranges.next().expect("infinite iterator");
        if !root_ranges.is_empty() {
            self.store()
                .export_bao(root, root_ranges.clone())
                .write_with_progress(&mut send, &mut context, &root, 0)
                .await?;
        }
        if request.ranges.is_blob() {
            // we are done
            send.finish().anyerr()?;
            push_outcome(&mut recv).await?;
            return Ok(Default::default());
        }
        let mut hash_seq = LazyHashSeq::new(self.store().blobs().clone(), root);
        for (offset, child_ranges) in request.ranges.iter_non_empty_infinite() {
            if offset == 0 {
                continue;
            }
            let Some(child_hash) = hash_seq.get(offset - 1).await? else {
                break;
            };
            self.store()
                .export_bao(child_hash, child_ranges.clone())
                .write_with_progress(&mut send, &mut context, &child_hash, offset)
                .await?;
        }
        send.finish().anyerr()?;
        push_outcome(&mut recv).await?;
        Ok(Default::default())
    }

    pub fn execute_get(&self, conn: impl GetStreamPair, request: GetRequest) -> GetProgress {
        self.execute_get_with_opts(conn, request)
    }

    pub fn execute_get_with_opts(
        &self,
        conn: impl GetStreamPair,
        request: GetRequest,
    ) -> GetProgress {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let tx2 = tx.clone();
        let sink = TokioMpscSenderSink(tx).with_map(GetProgressItem::Progress);
        let this = self.clone();
        let fut = async move {
            let res = this.execute_get_sink(conn, request, sink).await.into();
            tx2.send(res).await.ok();
        };
        GetProgress {
            rx,
            fut: Box::pin(fut),
        }
    }

    /// Execute a get request *without* taking the locally available ranges into account.
    ///
    /// You can provide a progress channel to get updates on the download progress. This progress
    /// is the aggregated number of downloaded payload bytes in the request.
    ///
    /// This will download the data again even if the data is locally present.
    ///
    /// This will return the stats of the download.
    pub(crate) async fn execute_get_sink(
        &self,
        conn: impl GetStreamPair,
        request: GetRequest,
        mut progress: impl Sink<u64, Error = irpc::channel::SendError>,
    ) -> GetResult<Stats> {
        let store = self.store();
        let root = request.hash;
        let conn = conn
            .open_stream_pair()
            .await
            .map_err(|e| e!(InitialNextError::Open, e))?;
        // I am cloning the connection, but it's fine because the original connection or ConnectionRef stays alive
        // for the duration of the operation.
        let connected =
            AtConnected::new(conn.t0, conn.recv, conn.send, request, Default::default());
        trace!("Getting header");
        // read the header
        let next_child = match connected
            .next()
            .await
            .map_err(|e| e!(GetError::ConnectedNext, e))?
        {
            ConnectedNext::StartRoot(at_start_root) => {
                let header = at_start_root.next();
                let end = get_blob_ranges_impl(header, root, store, &mut progress, Drain).await?;
                match end.next() {
                    EndBlobNext::MoreChildren(at_start_child) => Ok(at_start_child),
                    EndBlobNext::Closing(at_closing) => Err(at_closing),
                }
            }
            ConnectedNext::StartChild(at_start_child) => Ok(at_start_child),
            ConnectedNext::Closing(at_closing) => Err(at_closing),
        };
        // read the rest, if any
        let at_closing = match next_child {
            Ok(at_start_child) => {
                let mut next_child = Ok(at_start_child);
                let mut hash_seq = LazyHashSeq::new(store.blobs().clone(), root);
                loop {
                    let at_start_child = match next_child {
                        Ok(at_start_child) => at_start_child,
                        Err(at_closing) => break at_closing,
                    };
                    let offset = at_start_child.offset() - 1;
                    let hash = hash_seq.get(offset).await.map_err(|e| match e {
                        e @ LazyHashSeqError::InvalidHashSeq { .. } => {
                            e!(GetError::BadRequest, e.into())
                        }
                        e => e!(GetError::LocalFailure, e.into()),
                    })?;
                    let Some(hash) = hash else {
                        break at_start_child.finish();
                    };
                    trace!("getting child {offset} {}", hash.fmt_short());
                    let header = at_start_child.next(hash);
                    let end =
                        get_blob_ranges_impl(header, hash, store, &mut progress, Drain).await?;
                    next_child = match end.next() {
                        EndBlobNext::MoreChildren(at_start_child) => Ok(at_start_child),
                        EndBlobNext::Closing(at_closing) => Err(at_closing),
                    }
                }
            }
            Err(at_closing) => at_closing,
        };
        // read the rest, if any
        let stats = at_closing
            .next()
            .await
            .map_err(|e| e!(GetError::AtClosingNext, e))?;
        trace!(?stats, "get hash seq done");
        Ok(stats)
    }

    pub fn execute_get_many(&self, conn: Connection, request: GetManyRequest) -> GetProgress {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let tx2 = tx.clone();
        let sink = TokioMpscSenderSink(tx).with_map(GetProgressItem::Progress);
        let this = self.clone();
        let fut = async move {
            let res = this.execute_get_many_sink(conn, request, sink).await.into();
            tx2.send(res).await.ok();
        };
        GetProgress {
            rx,
            fut: Box::pin(fut),
        }
    }

    /// Execute a get request *without* taking the locally available ranges into account.
    ///
    /// You can provide a progress channel to get updates on the download progress. This progress
    /// is the aggregated number of downloaded payload bytes in the request.
    ///
    /// This will download the data again even if the data is locally present.
    ///
    /// This will return the stats of the download.
    pub async fn execute_get_many_sink(
        &self,
        conn: Connection,
        request: GetManyRequest,
        mut progress: impl Sink<u64, Error = irpc::channel::SendError>,
    ) -> GetResult<Stats> {
        let store = self.store();
        let hash_seq = request.hashes.iter().copied().collect::<HashSeq>();
        let next_child = crate::get::fsm::start_get_many(conn, request, Default::default()).await?;
        // read all children.
        let at_closing = match next_child {
            Ok(at_start_child) => {
                let mut next_child = Ok(at_start_child);
                loop {
                    let at_start_child = match next_child {
                        Ok(at_start_child) => at_start_child,
                        Err(at_closing) => break at_closing,
                    };
                    let offset = at_start_child.offset();
                    let Some(hash) = hash_seq.get(offset as usize) else {
                        break at_start_child.finish();
                    };
                    trace!("getting child {offset} {}", hash.fmt_short());
                    let header = at_start_child.next(hash);
                    let end =
                        get_blob_ranges_impl(header, hash, store, &mut progress, Drain).await?;
                    next_child = match end.next() {
                        EndBlobNext::MoreChildren(at_start_child) => Ok(at_start_child),
                        EndBlobNext::Closing(at_closing) => Err(at_closing),
                    }
                }
            }
            Err(at_closing) => at_closing,
        };
        // read the rest, if any
        let stats = at_closing
            .next()
            .await
            .map_err(|e| e!(GetError::AtClosingNext, e))?;
        trace!(?stats, "get hash seq done");
        Ok(stats)
    }
}

/// Failures for a get operation
#[allow(missing_docs)]
#[non_exhaustive]
#[stack_error(derive, add_meta)]
pub enum ExecuteError {
    /// Network or IO operation failed.
    #[error("Unable to open bidi stream")]
    Connection {
        #[error(std_err)]
        source: iroh::endpoint::ConnectionError,
    },
    #[error("Unable to read from the remote")]
    Read {
        #[error(std_err)]
        source: iroh::endpoint::ReadError,
    },
    #[error("Error sending the request")]
    Send {
        #[error(std_err)]
        source: crate::get::fsm::ConnectedNextError,
    },
    #[error("Unable to read size")]
    Size {
        #[error(std_err)]
        source: crate::get::fsm::AtBlobHeaderNextError,
    },
    #[error("Error while decoding the data")]
    Decode {
        #[error(std_err)]
        source: crate::get::fsm::DecodeError,
    },
    #[error("Internal error while reading the hash sequence")]
    ExportBao { source: api::ExportBaoError },
    #[error("Hash sequence has an invalid length")]
    InvalidHashSeq { source: AnyError },
    #[error("Internal error importing the data")]
    ImportBao { source: crate::api::RequestError },
    #[error("Error sending download progress - receiver closed")]
    SendDownloadProgress { source: irpc::channel::SendError },
    #[error("Internal error importing the data")]
    MpscSend {
        #[error(std_err)]
        source: tokio::sync::mpsc::error::SendError<BaoContentItem>,
    },
}

pub trait GetStreamPair: Send + 'static {
    fn open_stream_pair(
        self,
    ) -> impl Future<Output = io::Result<StreamPair<impl RecvStream, impl SendStream>>> + Send + 'static;
}

impl<R: RecvStream + 'static, W: SendStream + 'static> GetStreamPair for StreamPair<R, W> {
    async fn open_stream_pair(self) -> io::Result<StreamPair<impl RecvStream, impl SendStream>> {
        Ok(self)
    }
}

impl GetStreamPair for Connection {
    async fn open_stream_pair(
        self,
    ) -> io::Result<StreamPair<impl crate::util::RecvStream, impl crate::util::SendStream>> {
        let connection_id = self.stable_id() as u64;
        let (send, recv) = self.open_bi().await?;
        Ok(StreamPair::new(connection_id, recv, send))
    }
}

fn get_buffer_size(size: NonZeroU64) -> usize {
    (size.get() / (IROH_BLOCK_SIZE.bytes() as u64) + 2).min(64) as usize
}

/// Reads one blob of a get response into the store.
///
/// Each verified leaf goes to `leaves` after it was sent to the store.
async fn get_blob_ranges_impl<R: RecvStream, E>(
    header: AtBlobHeader<R>,
    hash: Hash,
    store: &Store,
    mut progress: impl Sink<u64, Error = irpc::channel::SendError>,
    mut leaves: impl Sink<Leaf, Error = E>,
) -> GetResult<AtEndBlob<R>>
where
    GetError: From<E>,
{
    let (mut content, size) = header
        .next()
        .await
        .map_err(|e| e!(GetError::AtBlobHeaderNext, e))?;
    let Some(size) = NonZeroU64::new(size) else {
        return if hash == Hash::EMPTY {
            let end = content.drain().await.map_err(|e| e!(GetError::Decode, e))?;
            Ok(end)
        } else {
            Err(e!(
                GetError::Decode,
                DecodeError::leaf_hash_mismatch(ChunkNum(0))
            ))
        };
    };
    let buffer_size = get_buffer_size(size);
    trace!(%size, %buffer_size, "get blob");
    let handle = store
        .import_bao(hash, size, buffer_size)
        .await
        .map_err(|e| e!(GetError::LocalFailure, e.into()))?;
    let write = async move {
        GetResult::Ok(loop {
            match content.next().await {
                BlobContentNext::More((next, res)) => {
                    let item = res.map_err(|e| e!(GetError::Decode, e))?;
                    progress
                        .send(next.stats().payload_bytes_read)
                        .await
                        .map_err(|e| e!(GetError::LocalFailure, e.into()))?;
                    let leaf = match &item {
                        BaoContentItem::Leaf(leaf) => Some(Leaf {
                            offset: leaf.offset,
                            data: leaf.data.clone(),
                        }),
                        BaoContentItem::Parent(_) => None,
                    };
                    handle
                        .tx
                        .send(item)
                        .await
                        .map_err(|e| e!(GetError::IrpcSend, e))?;
                    if let Some(leaf) = leaf {
                        leaves.send(leaf).await?;
                    }
                    content = next;
                }
                BlobContentNext::Done(end) => {
                    drop(handle.tx);
                    break end;
                }
            }
        })
    };
    let complete = async move {
        handle
            .rx
            .await
            .map_err(|e| {
                e!(
                    GetError::LocalFailure,
                    n0_error::anyerr!("error reading from import stream: {e}")
                )
            })?
            .map_err(|e| e!(GetError::LocalFailure, e.into()))
    };
    let (_, end) = tokio::try_join!(complete, write)?;
    Ok(end)
}

/// Sends the requested bytes of a blob in offset order.
///
/// The bytes come from fetched leaves or from the store. Fetched leaves arrive
/// in ascending order. A requested byte before a leaf that no earlier leaf
/// covered is in a chunk that was not missing, so it comes from the store.
struct RangesOutput<'a> {
    store: &'a Store,
    hash: Hash,
    ranges: &'a RangeSet2<u64>,
    /// The offset up to which the requested bytes were sent.
    sent: u64,
    co: &'a Co<FetchRangesItem>,
}

impl RangesOutput<'_> {
    /// Sends the requested bytes from the store, up to `end`.
    async fn send_stored_until(&mut self, end: u64) -> GetResult<()> {
        let stored = self.ranges & &RangeSet2::from(self.sent..end);
        self.sent = self.sent.max(end);
        self.send_from_store(stored).await
    }

    /// Sends the requested bytes from the store, up to the end of the blob.
    async fn send_stored_rest(&mut self) -> GetResult<()> {
        let stored = self.ranges & &RangeSet2::from(self.sent..);
        self.send_from_store(stored).await
    }

    async fn send_from_store(&mut self, stored: RangeSet2<u64>) -> GetResult<()> {
        if stored.is_empty() {
            return Ok(());
        }
        let mut items = self.store.export_ranges(self.hash, stored).stream();
        while let Some(item) = items.next().await {
            match item {
                ExportRangesItem::Size(_) => {}
                ExportRangesItem::Data(leaf) => self.co.yield_(FetchRangesItem::Data(leaf)).await,
                ExportRangesItem::Error(cause) => {
                    return Err(e!(GetError::LocalFailure, cause.into()))
                }
            }
        }
        Ok(())
    }
}

impl Sink<Leaf> for RangesOutput<'_> {
    type Error = GetError;

    async fn send(&mut self, leaf: Leaf) -> GetResult<()> {
        self.send_stored_until(leaf.offset).await?;
        let end = leaf.offset + leaf.data.len() as u64;
        let fetched = self.ranges & &RangeSet2::from(self.sent..end);
        for range in fetched.iter() {
            let (start, stop) = match range {
                RangeSetRange::Range(range) => (*range.start, *range.end),
                RangeSetRange::RangeFrom(range) => (*range.start, end),
            };
            let data = leaf
                .data
                .slice((start - leaf.offset) as usize..(stop - leaf.offset) as usize);
            self.co
                .yield_(FetchRangesItem::Data(Leaf {
                    offset: start,
                    data,
                }))
                .await;
        }
        self.sent = self.sent.max(end);
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct HashSeqChunk {
    /// the offset of the first hash in this chunk, in bytes
    offset: u64,
    /// the hashes in this chunk
    chunk: HashSeq,
}

impl TryFrom<Leaf> for HashSeqChunk {
    type Error = AnyError;

    fn try_from(leaf: Leaf) -> Result<Self, Self::Error> {
        let offset = leaf.offset;
        let chunk = HashSeq::try_from(leaf.data)?;
        Ok(Self { offset, chunk })
    }
}

impl IntoIterator for HashSeqChunk {
    type Item = Hash;
    type IntoIter = HashSeqIter;

    fn into_iter(self) -> Self::IntoIter {
        self.chunk.into_iter()
    }
}

impl HashSeqChunk {
    pub fn base(&self) -> u64 {
        self.offset / 32
    }
}

/// Waits for the provider to end its half of a push stream.
///
/// The provider sends no data on it. It finishes its half once the pushed data
/// is stored, and resets it with an error code if it rejects the request or
/// fails to store the data.
async fn push_outcome(recv: &mut iroh::endpoint::RecvStream) -> Result<()> {
    recv.read_to_end(0).await.std_context("push failed")?;
    Ok(())
}

async fn write_push_request(
    request: PushRequest,
    stream: &mut impl SendStream,
) -> Result<PushRequest> {
    let mut request_bytes = Vec::new();
    request_bytes.push(RequestType::Push as u8);
    request_bytes.write_length_prefixed(&request).unwrap();
    stream.send_bytes(request_bytes.into()).await?;
    Ok(request)
}

async fn write_observe_request(
    request: ObserveRequest,
    stream: &mut impl SendStream,
) -> io::Result<()> {
    let request = Request::Observe(request);
    let request_bytes = postcard::to_allocvec(&request)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    stream.send_bytes(request_bytes.into()).await?;
    Ok(())
}

struct StreamContext<S> {
    payload_bytes_sent: u64,
    sender: S,
}

impl<S> WriteProgress for StreamContext<S>
where
    S: Sink<u64, Error = irpc::channel::SendError>,
{
    async fn notify_payload_write(
        &mut self,
        _index: u64,
        _offset: u64,
        len: usize,
    ) -> ClientResult {
        self.payload_bytes_sent += len as u64;
        self.sender
            .send(self.payload_bytes_sent)
            .await
            .map_err(|e| n0_error::e!(ProgressError::Internal, e.into()))?;
        Ok(())
    }

    fn log_other_write(&mut self, _len: usize) {}

    async fn send_transfer_started(&mut self, _index: u64, _hash: &Hash, _size: u64) {}
}

#[cfg(test)]
#[cfg(feature = "fs-store")]
mod tests {
    use std::{path::Path, sync::Arc, time::Duration};

    use bao_tree::{io::round_up_to_chunks, ChunkNum, ChunkRanges};
    use bytes::Bytes;
    use iroh::{
        endpoint::{Connection, VarInt},
        protocol::Router,
    };
    use n0_future::{task::AbortOnDropHandle, Stream, StreamExt};
    use range_collections::RangeSet2;
    use testresult::TestResult;
    use tokio::sync::{mpsc, watch};

    use super::FetchRangesItem;
    use crate::{
        api::{
            blobs::{Bitfield, Blobs},
            Store,
        },
        get::{GetError, GetResult, Stats, StreamPair},
        protocol::{ChunkRangesExt, ChunkRangesSeq, GetRequest},
        provider::events::{EventMask, EventSender, ProviderMessage, RequestMode, RequestUpdate},
        store::{
            fs::{
                options::Options,
                tests::{test_data, INTERESTING_SIZES},
                FsStore,
            },
            mem::MemStore,
            util::{observer::Combine, tests::create_n0_bao},
            GcConfig, ProtectCb, ProtectOutcome,
        },
        tests::{
            add_test_hash_seq, add_test_hash_seq_incomplete, node_test_setup_fs,
            node_test_setup_mem, node_test_setup_with_events_fs, node_test_setup_with_events_mem,
        },
        util::{AsyncWriteSendStream, AsyncWriteSendStreamExtra},
        Hash, HashAndFormat,
    };

    #[tokio::test]
    async fn test_local_info_raw() -> TestResult<()> {
        let td = tempfile::tempdir()?;
        let store = FsStore::load(td.path().join("blobs.db")).await?;
        let blobs = store.blobs();
        let tt = blobs.add_slice(b"test").temp_tag().await?;
        let hash = tt.hash();
        let info = store.remote().local(hash).await?;
        assert_eq!(info.bitfield.ranges, ChunkRanges::all());
        assert_eq!(info.local_bytes(), 4);
        assert!(info.is_complete());
        assert_eq!(
            info.missing(),
            GetRequest::new(hash, ChunkRangesSeq::empty())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_local_info_hash_seq_large() -> TestResult<()> {
        let sizes = (0..1024 + 5).collect::<Vec<_>>();
        let relevant_sizes = sizes[32 * 16..32 * 32]
            .iter()
            .map(|x| *x as u64)
            .sum::<u64>();
        let td = tempfile::tempdir()?;
        let hash_seq_ranges = ChunkRanges::chunks(16..32);
        let store = FsStore::load(td.path().join("blobs.db")).await?;
        {
            // only add the hash seq itself, and only the first chunk of the children
            let present = |i| {
                if i == 0 {
                    hash_seq_ranges.clone()
                } else {
                    ChunkRanges::from(..ChunkNum(1))
                }
            };
            let content = add_test_hash_seq_incomplete(&store, sizes, present).await?;
            let info = store.remote().local(content).await?;
            assert_eq!(info.bitfield.ranges, hash_seq_ranges);
            assert!(!info.is_complete());
            assert_eq!(info.local_bytes(), relevant_sizes + 16 * 1024);
        }

        Ok(())
    }

    async fn test_observe_partial(blobs: &Blobs) -> TestResult<()> {
        let sizes = INTERESTING_SIZES;
        for size in sizes {
            let data = test_data(size);
            let ranges = ChunkRanges::chunk(0);
            let (hash, bao) = create_n0_bao(&data, &ranges)?;
            blobs.import_bao_bytes(hash, ranges.clone(), bao).await?;
            let bitfield = blobs.observe(hash).await?;
            if size > 1024 {
                assert_eq!(bitfield.ranges, ranges);
            } else {
                assert_eq!(bitfield.ranges, ChunkRanges::all());
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_observe_partial_mem() -> TestResult<()> {
        let store = MemStore::new();
        test_observe_partial(store.blobs()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_observe_partial_fs() -> TestResult<()> {
        let td = tempfile::tempdir()?;
        let store = FsStore::load(td.path()).await?;
        test_observe_partial(store.blobs()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_local_info_hash_seq() -> TestResult<()> {
        let sizes = INTERESTING_SIZES;
        let total_size = sizes.iter().map(|x| *x as u64).sum::<u64>();
        let hash_seq_size = (sizes.len() as u64) * 32;
        let td = tempfile::tempdir()?;
        let store = FsStore::load(td.path().join("blobs.db")).await?;
        {
            // only add the hash seq itself, none of the children
            let present = |i| {
                if i == 0 {
                    ChunkRanges::all()
                } else {
                    ChunkRanges::empty()
                }
            };
            let content = add_test_hash_seq_incomplete(&store, sizes, present).await?;
            let info = store.remote().local(content).await?;
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size);
            assert!(!info.is_complete());
            assert_eq!(
                info.missing(),
                GetRequest::new(
                    content.hash,
                    ChunkRangesSeq::from_ranges([
                        ChunkRanges::empty(), // we have the hash seq itself
                        ChunkRanges::empty(), // we always have the empty blob
                        ChunkRanges::all(),   // we miss all the remaining blobs (sizes.len() - 1)
                        ChunkRanges::all(),
                        ChunkRanges::all(),
                        ChunkRanges::all(),
                        ChunkRanges::all(),
                        ChunkRanges::all(),
                        ChunkRanges::all(),
                    ])
                )
            );
            store.tags().delete_all().await?;
        }
        {
            // only add the hash seq itself, and only the first chunk of the children
            let present = |i| {
                if i == 0 {
                    ChunkRanges::all()
                } else {
                    ChunkRanges::from(..ChunkNum(1))
                }
            };
            let content = add_test_hash_seq_incomplete(&store, sizes, present).await?;
            let info = store.remote().local(content).await?;
            let first_chunk_size = sizes.into_iter().map(|x| x.min(1024) as u64).sum::<u64>();
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size + first_chunk_size);
            assert!(!info.is_complete());
            assert_eq!(
                info.missing(),
                GetRequest::new(
                    content.hash,
                    ChunkRangesSeq::from_ranges([
                        ChunkRanges::empty(), // we have the hash seq itself
                        ChunkRanges::empty(), // we always have the empty blob
                        ChunkRanges::empty(), // size=1
                        ChunkRanges::empty(), // size=1024
                        ChunkRanges::chunks(1..),
                        ChunkRanges::chunks(1..),
                        ChunkRanges::chunks(1..),
                        ChunkRanges::chunks(1..),
                        ChunkRanges::chunks(1..),
                    ])
                )
            );
        }
        {
            let content = add_test_hash_seq(&store, sizes).await?;
            let info = store.remote().local(content).await?;
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), total_size + hash_seq_size);
            assert!(info.is_complete());
            assert_eq!(
                info.missing(),
                GetRequest::new(content.hash, ChunkRangesSeq::empty())
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_local_info_complex_request() -> TestResult<()> {
        let sizes = INTERESTING_SIZES;
        let hash_seq_size = (sizes.len() as u64) * 32;
        let td = tempfile::tempdir()?;
        let store = FsStore::load(td.path().join("blobs.db")).await?;
        // only add the hash seq itself, and only the first chunk of the children
        let present = |i| {
            if i == 0 {
                ChunkRanges::all()
            } else {
                ChunkRanges::chunks(..2)
            }
        };
        let content = add_test_hash_seq_incomplete(&store, sizes, present).await?;
        {
            let request: GetRequest = GetRequest::builder()
                .root(ChunkRanges::all())
                .build(content.hash);
            let info = store.remote().local_for_request(request).await?;
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size);
            assert!(info.is_complete());
        }
        {
            let request: GetRequest = GetRequest::builder()
                .root(ChunkRanges::all())
                .next(ChunkRanges::all())
                .build(content.hash);
            let info = store.remote().local_for_request(request).await?;
            let expected_child_sizes = sizes
                .into_iter()
                .take(1)
                .map(|x| 1024.min(x as u64))
                .sum::<u64>();
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size + expected_child_sizes);
            assert!(info.is_complete());
        }
        {
            let request: GetRequest = GetRequest::builder()
                .root(ChunkRanges::all())
                .next(ChunkRanges::all())
                .next(ChunkRanges::all())
                .build(content.hash);
            let info = store.remote().local_for_request(request).await?;
            let expected_child_sizes = sizes
                .into_iter()
                .take(2)
                .map(|x| 1024.min(x as u64))
                .sum::<u64>();
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size + expected_child_sizes);
            assert!(info.is_complete());
        }
        {
            let request: GetRequest = GetRequest::builder()
                .root(ChunkRanges::all())
                .next(ChunkRanges::chunk(0))
                .build_open(content.hash);
            let info = store.remote().local_for_request(request).await?;
            let expected_child_sizes = sizes.into_iter().map(|x| 1024.min(x as u64)).sum::<u64>();
            assert_eq!(info.bitfield.ranges, ChunkRanges::all());
            assert_eq!(info.local_bytes(), hash_seq_size + expected_child_sizes);
            assert!(info.is_complete());
        }
        Ok(())
    }

    /// Collects the stream of [`super::Remote::fetch_ranges`].
    ///
    /// Checks that each leaf has the right bytes of `data`, lies in `ranges`,
    /// and comes after the leaf before it. Returns the byte ranges the leaves
    /// cover, and the result that ends the stream.
    async fn collect_fetch(
        items: impl Stream<Item = FetchRangesItem>,
        data: &[u8],
        ranges: &RangeSet2<u64>,
    ) -> (RangeSet2<u64>, GetResult<Stats>) {
        let mut items = std::pin::pin!(items);
        let mut covered = RangeSet2::empty();
        let mut sent = 0;
        while let Some(item) = items.next().await {
            let result = match item {
                FetchRangesItem::Data(leaf) => {
                    let end = leaf.offset + leaf.data.len() as u64;
                    assert!(!leaf.data.is_empty(), "empty leaf at {}", leaf.offset);
                    assert!(leaf.offset >= sent, "leaf at {} after {sent}", leaf.offset);
                    assert_eq!(leaf.data, data[leaf.offset as usize..end as usize]);
                    let range = RangeSet2::from(leaf.offset..end);
                    assert!(
                        ranges.is_superset(&range),
                        "leaf {range:?} outside {ranges:?}"
                    );
                    covered |= range;
                    sent = end;
                    continue;
                }
                FetchRangesItem::Done(stats) => Ok(stats),
                FetchRangesItem::Error(cause) => Err(cause),
            };
            assert!(items.next().await.is_none(), "items after {result:?}");
            return (covered, result);
        }
        panic!("the stream ended without a result");
    }

    /// Returns the requested bytes of a blob of `size` bytes.
    fn clipped(ranges: &RangeSet2<u64>, size: usize) -> RangeSet2<u64> {
        ranges & &RangeSet2::from(0..size as u64)
    }

    /// Waits until `store` has the chunks of `hash` that cover `bytes`.
    async fn wait_for_bytes(store: &Store, hash: Hash, bytes: &RangeSet2<u64>) -> TestResult<()> {
        let chunks = round_up_to_chunks(bytes);
        let mut updates = store.observe(hash).stream().await?;
        let mut current = Bitfield::empty();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !current.ranges.is_superset(&chunks) {
                let update = updates.next().await.expect("observe ended");
                current = current.combine(update);
            }
        })
        .await?;
        Ok(())
    }

    /// The send half of a [`StreamPair`] that discards the request.
    struct Discard(tokio::io::Sink);

    impl AsyncWriteSendStreamExtra for Discard {
        fn inner(&mut self) -> &mut (impl tokio::io::AsyncWrite + Unpin + Send) {
            &mut self.0
        }

        fn reset(&mut self, _code: VarInt) -> std::io::Result<()> {
            Ok(())
        }

        async fn stopped(&mut self) -> std::io::Result<Option<VarInt>> {
            std::future::pending().await
        }

        fn id(&self) -> u64 {
            0
        }
    }

    /// Returns a provider that answers any request with `response`.
    fn canned(response: Bytes) -> StreamPair<Bytes, AsyncWriteSendStream<Discard>> {
        StreamPair::new(
            0,
            response,
            AsyncWriteSendStream::new(Discard(tokio::io::sink())),
        )
    }

    async fn connect(from: &Router, to: &Router) -> TestResult<Connection> {
        Ok(from
            .endpoint()
            .connect(to.endpoint().addr(), crate::ALPN)
            .await?)
    }

    /// Returns a provider and a reader, with fs stores below `dir`.
    async fn fs_nodes(
        dir: &Path,
        events: EventSender,
    ) -> TestResult<((Router, FsStore), (Router, FsStore))> {
        let (provider, provider_store, ..) =
            node_test_setup_with_events_fs(dir.join("provider"), events).await?;
        let (reader, reader_store, ..) = node_test_setup_fs(dir.join("reader")).await?;
        Ok(((provider, provider_store), (reader, reader_store)))
    }

    /// Returns a provider and a reader, with mem stores.
    async fn mem_nodes(
        events: EventSender,
    ) -> TestResult<((Router, MemStore), (Router, MemStore))> {
        let (provider, provider_store, _) = node_test_setup_with_events_mem(events).await?;
        let (reader, reader_store, _) = node_test_setup_mem().await?;
        Ok(((provider, provider_store), (reader, reader_store)))
    }

    /// A reader without the blob gets the requested bytes, and stores them.
    async fn fetch_ranges_missing(
        provider: &Router,
        provider_store: &Store,
        reader: &Router,
        reader_store: &Store,
    ) -> TestResult<()> {
        let size = 1024 * 1024 + 7;
        let data = test_data(size);
        let hash = provider_store.add_bytes(data.clone()).await?.hash;
        let conn = connect(reader, provider).await?;
        // The first range is past the end. Without a verified size it counts
        // as missing, and the provider sends the last chunk, which has no
        // requested bytes.
        for ranges in [
            RangeSet2::from(2_000_000..3_000_000),
            RangeSet2::from(100_000..300_000),
            RangeSet2::from(900_000..),
        ] {
            let items = reader_store
                .remote()
                .fetch_ranges(conn.clone(), hash, ranges.clone());
            let (covered, result) = collect_fetch(items, &data, &ranges).await;
            assert!(result?.payload_bytes_read > 0);
            assert_eq!(covered, clipped(&ranges, size));
            // The fetch waits for the store, so the data is there now.
            let stored = reader_store.observe(hash).await?;
            assert!(stored.ranges.is_superset(&round_up_to_chunks(&ranges)));
        }
        // The fetches reached the end, so the size is verified.
        assert_eq!(
            reader_store.observe(hash).await?.validated_size(),
            Some(size as u64)
        );
        tokio::try_join!(provider.shutdown(), reader.shutdown())?;
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_missing_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let ((provider, provider_store), (reader, reader_store)) =
            fs_nodes(dir.path(), EventSender::DEFAULT).await?;
        fetch_ranges_missing(&provider, &provider_store, &reader, &reader_store).await
    }

    #[tokio::test]
    async fn fetch_ranges_missing_mem() -> TestResult<()> {
        let ((provider, provider_store), (reader, reader_store)) =
            mem_nodes(EventSender::DEFAULT).await?;
        fetch_ranges_missing(&provider, &provider_store, &reader, &reader_store).await
    }

    /// A reader with part of the blob asks the provider only for the rest.
    ///
    /// The provider has only the chunk groups that the reader lacks, so a
    /// fetch fails if it asks for more. The cases start with a missing part,
    /// start with a stored part, and end with a stored part.
    async fn fetch_ranges_partly_present(
        provider: &Router,
        provider_store: &Store,
        reader: &Router,
        reader_store: &Store,
    ) -> TestResult<()> {
        let stored = ChunkRanges::chunks(16..48) | ChunkRanges::chunks(80..96);
        let cases = [
            RangeSet2::from(10_000..60_000) | RangeSet2::from(70_000..120_000),
            RangeSet2::from(20_000..55_000),
            RangeSet2::from(0..40_000),
        ];
        let conn = connect(reader, provider).await?;
        // A different size for each case, so each case has its own blob.
        for (size, ranges) in (200_000..).zip(cases) {
            let data = test_data(size);
            let (hash, bao) = create_n0_bao(&data, &stored)?;
            reader_store
                .import_bao_bytes(hash, stored.clone(), bao)
                .await?;
            let rest = ChunkRanges::all() - &stored;
            let (_, bao) = create_n0_bao(&data, &rest)?;
            provider_store.import_bao_bytes(hash, rest, bao).await?;
            let items = reader_store
                .remote()
                .fetch_ranges(conn.clone(), hash, ranges.clone());
            let (covered, result) = collect_fetch(items, &data, &ranges).await;
            let stats = result?;
            assert_eq!(covered, clipped(&ranges, size));
            // The ranges end before the blob, so the missing chunks are bounded.
            let missing = round_up_to_chunks(&ranges) - &stored;
            let missing_bytes = missing
                .boundaries()
                .as_chunks::<2>()
                .0
                .iter()
                .map(|[start, end]| end.to_bytes() - start.to_bytes())
                .sum::<u64>();
            assert_eq!(stats.payload_bytes_read, missing_bytes);
        }
        tokio::try_join!(provider.shutdown(), reader.shutdown())?;
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_partly_present_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let ((provider, provider_store), (reader, reader_store)) =
            fs_nodes(dir.path(), EventSender::DEFAULT).await?;
        fetch_ranges_partly_present(&provider, &provider_store, &reader, &reader_store).await
    }

    #[tokio::test]
    async fn fetch_ranges_partly_present_mem() -> TestResult<()> {
        let ((provider, provider_store), (reader, reader_store)) =
            mem_nodes(EventSender::DEFAULT).await?;
        fetch_ranges_partly_present(&provider, &provider_store, &reader, &reader_store).await
    }

    /// A reader that has the requested bytes does not open the connection.
    ///
    /// The connection fails the fetch if it is used. The cases are a complete
    /// blob, also with ranges past its end, and stored chunks of a partial blob.
    async fn fetch_ranges_present(store: &Store) -> TestResult<()> {
        let size = 100_000;
        let data = test_data(size);
        let complete = store.add_bytes(data.clone()).await?.hash;
        let partial_data = test_data(size + 1);
        let stored = ChunkRanges::chunks(..32);
        let (partial, bao) = create_n0_bao(&partial_data, &stored)?;
        store.import_bao_bytes(partial, stored, bao).await?;
        let cases = [
            (complete, &data, RangeSet2::from(1000..5000)),
            (complete, &data, RangeSet2::from(50_000..)),
            (complete, &data, RangeSet2::from(200_000..300_000)),
            (partial, &partial_data, RangeSet2::from(1000..20_000)),
            (complete, &data, RangeSet2::empty()),
        ];
        for (hash, data, ranges) in cases {
            let items = store
                .remote()
                .fetch_ranges(canned(Bytes::new()), hash, ranges.clone());
            let (covered, result) = collect_fetch(items, data, &ranges).await;
            assert_eq!(result?, Stats::default());
            assert_eq!(covered, clipped(&ranges, data.len()));
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_present_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let store = FsStore::load(dir.path().join("blobs.db")).await?;
        fetch_ranges_present(&store).await
    }

    #[tokio::test]
    async fn fetch_ranges_present_mem() -> TestResult<()> {
        fetch_ranges_present(&MemStore::new()).await
    }

    /// Changes a valid response into a bad one.
    type Damage = fn(Vec<u8>) -> Bytes;

    /// A response that stops in the middle or has bad data fails the stream.
    ///
    /// The stream yields the verified bytes before the failure, and the store
    /// keeps them. The bytes of the bad leaf and after it never reach the
    /// caller.
    async fn fetch_ranges_bad_response(store: &Store) -> TestResult<()> {
        // A different size for each case, so each case has its own blob.
        let cases: [(usize, Damage); 2] = [
            (256 * 1024, |mut response| {
                response.truncate(response.len() / 2);
                response.into()
            }),
            (256 * 1024 + 1, |mut response| {
                let middle = response.len() / 2;
                response[middle] ^= 1;
                response.into()
            }),
        ];
        for (size, damage) in cases {
            let data = test_data(size);
            let ranges = RangeSet2::from(0..size as u64);
            let (hash, response) = create_n0_bao(&data, &round_up_to_chunks(&ranges))?;
            let items = store
                .remote()
                .fetch_ranges(canned(damage(response)), hash, ranges.clone());
            let (covered, result) = collect_fetch(items, &data, &ranges).await;
            assert!(matches!(result, Err(GetError::Decode { .. })), "{result:?}");
            let end = covered.boundaries().last().copied().unwrap_or_default();
            assert!(end > 0 && end < size as u64, "sent up to {end}");
            assert_eq!(covered, RangeSet2::from(0..end));
            wait_for_bytes(store, hash, &covered).await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_bad_response_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let store = FsStore::load(dir.path().join("blobs.db")).await?;
        fetch_ranges_bad_response(&store).await
    }

    #[tokio::test]
    async fn fetch_ranges_bad_response_mem() -> TestResult<()> {
        fetch_ranges_bad_response(&MemStore::new()).await
    }

    /// A provider that lacks data fails the stream at the first chunk it lacks.
    ///
    /// The provider resets its stream there. QUIC may drop the data before a
    /// reset that the reader did not read yet, so the stream yields a prefix,
    /// possibly empty, of the part the provider has, and the store keeps it.
    async fn fetch_ranges_provider_lacks_data(
        provider: &Router,
        provider_store: &Store,
        reader: &Router,
        reader_store: &Store,
    ) -> TestResult<()> {
        let size = 256 * 1024;
        let data = test_data(size);
        let ranges = RangeSet2::from(0..size as u64);
        let has = ChunkRanges::chunks(..32);
        let (hash, bao) = create_n0_bao(&data, &has)?;
        provider_store.import_bao_bytes(hash, has, bao).await?;
        let conn = connect(reader, provider).await?;
        let items = reader_store
            .remote()
            .fetch_ranges(conn.clone(), hash, ranges.clone());
        let (covered, result) = collect_fetch(items, &data, &ranges).await;
        assert!(result.is_err(), "{result:?}");
        let end = covered.boundaries().last().copied().unwrap_or_default();
        assert!(end <= 32 * 1024, "sent up to {end}");
        assert_eq!(covered, RangeSet2::from(0..end));
        wait_for_bytes(reader_store, hash, &covered).await?;

        // A blob the provider does not have at all fails before any data.
        let other = test_data(size + 1);
        let items = reader_store
            .remote()
            .fetch_ranges(conn, Hash::new(&other), ranges.clone());
        let (covered, result) = collect_fetch(items, &other, &ranges).await;
        assert!(
            matches!(result, Err(GetError::AtBlobHeaderNext { .. })),
            "{result:?}"
        );
        assert!(covered.is_empty());
        tokio::try_join!(provider.shutdown(), reader.shutdown())?;
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_provider_lacks_data_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let ((provider, provider_store), (reader, reader_store)) =
            fs_nodes(dir.path(), EventSender::DEFAULT).await?;
        fetch_ranges_provider_lacks_data(&provider, &provider_store, &reader, &reader_store).await
    }

    #[tokio::test]
    async fn fetch_ranges_provider_lacks_data_mem() -> TestResult<()> {
        let ((provider, provider_store), (reader, reader_store)) =
            mem_nodes(EventSender::DEFAULT).await?;
        fetch_ranges_provider_lacks_data(&provider, &provider_store, &reader, &reader_store).await
    }

    /// Returns a GC config that runs GC often, and a count of its runs.
    ///
    /// The count goes up before each sweep. Once it went up twice, a whole run
    /// started and ended in between.
    fn counted_gc() -> (GcConfig, watch::Receiver<u64>) {
        let (count, runs) = watch::channel(0);
        let add_protected: ProtectCb = Arc::new(move |_live| {
            count.send_modify(|runs| *runs += 1);
            Box::pin(async { ProtectOutcome::Continue })
        });
        let config = GcConfig {
            interval: Duration::from_millis(10),
            add_protected: Some(add_protected),
        };
        (config, runs)
    }

    /// GC during a fetch keeps the blob, also the part that was stored before.
    async fn fetch_ranges_survives_gc(
        store: &Store,
        mut runs: watch::Receiver<u64>,
    ) -> TestResult<()> {
        let size = 256 * 1024;
        let data = test_data(size);
        let stored = ChunkRanges::chunks(64..128);
        let (hash, bao) = create_n0_bao(&data, &stored)?;
        // Keeps the stored part until the fetch protects it.
        let tag = store.tags().temp_tag(HashAndFormat::raw(hash)).await?;
        store.import_bao_bytes(hash, stored.clone(), bao).await?;
        let ranges = RangeSet2::from(0..size as u64);
        let (_, response) = create_n0_bao(&data, &(round_up_to_chunks(&ranges) - &stored))?;
        let mut items = store
            .remote()
            .fetch_ranges(canned(response.into()), hash, ranges.clone());
        let Some(FetchRangesItem::Data(first)) = items.next().await else {
            panic!("the stream did not start with data");
        };
        drop(tag);
        let after = *runs.borrow();
        tokio::time::timeout(
            Duration::from_secs(10),
            runs.wait_for(|runs| *runs >= after + 2),
        )
        .await??;
        let (covered, result) = collect_fetch(items, &data, &ranges).await;
        result?;
        let first = RangeSet2::from(first.offset..first.offset + first.data.len() as u64);
        assert_eq!(covered | first, ranges);
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_survives_gc_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let (gc, runs) = counted_gc();
        let options = Options {
            gc: Some(gc),
            ..Options::new(dir.path())
        };
        let store = FsStore::load_with_opts(dir.path().join("blobs.db"), options).await?;
        fetch_ranges_survives_gc(&store, runs).await
    }

    #[tokio::test]
    async fn fetch_ranges_survives_gc_mem() -> TestResult<()> {
        let (gc, runs) = counted_gc();
        let store = MemStore::new_with_opts(crate::store::mem::Options {
            gc_config: Some(gc),
        });
        fetch_ranges_survives_gc(&store, runs).await
    }

    /// Returns provider events that report how each get request ends.
    fn get_request_ends() -> (
        EventSender,
        mpsc::Receiver<RequestUpdate>,
        AbortOnDropHandle<()>,
    ) {
        let mask = EventMask {
            get: RequestMode::NotifyLog,
            ..EventMask::DEFAULT
        };
        let (events, mut messages) = EventSender::channel(16, mask);
        let (ends_tx, ends) = mpsc::channel(16);
        let task = AbortOnDropHandle::new(n0_future::task::spawn(async move {
            while let Some(message) = messages.recv().await {
                let ProviderMessage::GetRequestReceivedNotify(mut request) = message else {
                    continue;
                };
                while let Ok(Some(update)) = request.rx.recv().await {
                    if matches!(
                        update,
                        RequestUpdate::Completed(_) | RequestUpdate::Aborted(_)
                    ) {
                        ends_tx.send(update).await.ok();
                    }
                }
            }
        }));
        (events, ends, task)
    }

    /// Dropping the stream stops the provider, and the store keeps the yielded bytes.
    async fn fetch_ranges_dropped(
        provider: &Router,
        provider_store: &Store,
        reader: &Router,
        reader_store: &Store,
        mut ends: mpsc::Receiver<RequestUpdate>,
    ) -> TestResult<()> {
        // More than the QUIC stream window and send buffer hold, so the
        // provider cannot finish while the reader does not read.
        let size = 32 * 1024 * 1024;
        let data = test_data(size);
        let hash = provider_store.add_bytes(data).await?.hash;
        // The connection stays open, so only the stream can stop the provider.
        let conn = connect(reader, provider).await?;
        let mut items = reader_store
            .remote()
            .fetch_ranges(conn.clone(), hash, 0..size as u64);
        let Some(FetchRangesItem::Data(first)) = items.next().await else {
            panic!("the stream did not start with data");
        };
        drop(items);
        let end = tokio::time::timeout(Duration::from_secs(10), ends.recv()).await?;
        assert!(matches!(end, Some(RequestUpdate::Aborted(_))), "{end:?}");
        let seen = RangeSet2::from(first.offset..first.offset + first.data.len() as u64);
        wait_for_bytes(reader_store, hash, &seen).await?;
        assert!(!reader_store.observe(hash).await?.is_complete());
        assert!(conn.close_reason().is_none());
        tokio::try_join!(provider.shutdown(), reader.shutdown())?;
        Ok(())
    }

    #[tokio::test]
    async fn fetch_ranges_dropped_fs() -> TestResult<()> {
        let dir = tempfile::tempdir()?;
        let (events, ends, _task) = get_request_ends();
        let ((provider, provider_store), (reader, reader_store)) =
            fs_nodes(dir.path(), events).await?;
        fetch_ranges_dropped(&provider, &provider_store, &reader, &reader_store, ends).await
    }

    #[tokio::test]
    async fn fetch_ranges_dropped_mem() -> TestResult<()> {
        let (events, ends, _task) = get_request_ends();
        let ((provider, provider_store), (reader, reader_store)) = mem_nodes(events).await?;
        fetch_ranges_dropped(&provider, &provider_store, &reader, &reader_store, ends).await
    }
}
