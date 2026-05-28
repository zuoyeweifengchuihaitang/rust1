//! Pack encoder capable of building streamed `.pack`/`.idx` pairs with optional delta compression,
//! windowing, and asynchronous writers.

use std::{
    cmp::Ordering,
    collections::VecDeque,
    hash::{Hash, Hasher},
    io::Write,
    path::{Path, PathBuf},
};

use ahash::AHasher;
// use libc::ungetc;
use chrono::Utc;
use flate2::write::ZlibEncoder;
use natord::compare;
use rayon::prelude::*;
//use tokio::io::AsyncWriteExt;
use tokio::io::AsyncWriteExt as TokioAsyncWriteExt;
use tokio::{fs::File, sync::mpsc, task::JoinHandle};

//use std::io as stdio;
use crate::delta;
use crate::{
    errors::GitError,
    hash::ObjectHash,
    internal::{
        metadata::{EntryMeta, MetaAttached},
        object::types::ObjectType,
        pack::{entry::Entry, index_entry::IndexEntry, pack_index::IdxBuilder},
    },
    time_it,
    utils::HashAlgorithm,
    zstdelta,
};

const MAX_CHAIN_LEN: usize = 50;
const MIN_DELTA_RATE: f64 = 0.5; // minimum delta rate
//const MAX_ZSTDELTA_CHAIN_LEN: usize = 50;

/// A encoder for generating pack files with delta objects.
pub struct PackEncoder {
    //path: Option<PathBuf>,
    object_number: usize,
    process_index: usize,
    window_size: usize,
    // window: VecDeque<(Entry, usize)>, // entry and offset
    pack_sender: Option<mpsc::Sender<Vec<u8>>>,
    idx_sender: Option<mpsc::Sender<Vec<u8>>>,
    //idx_sender: Option<mpsc::Sender<Vec<u8>>>,
    idx_entries: Option<Vec<IndexEntry>>,
    inner_offset: usize,       // offset of current entry
    inner_hash: HashAlgorithm, // introduce different hash algorithm
    final_hash: Option<ObjectHash>,
    start_encoding: bool,
}

/// Encode entries into a pack, write `.pack`/`.idx` files to `output_dir`.
/// - Spawns background writers to consume pack/idx channels to avoid back-pressure.
/// - Uses `window_size` to control delta: `0` means no delta (parallel encode), otherwise enable delta window.
/// # Arguments
/// * `raw_entries_rx` - receiver providing entries with metadata
/// * `object_number` - expected total object count for the pack header
/// * `output_dir` - target directory to place the generated files
/// * `window_size` - delta window size; `0` disables delta
/// # Returns
/// * `Ok(())` on success, `GitError` on failure
pub async fn encode_and_output_to_files(
    raw_entries_rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    object_number: usize,
    output_dir: PathBuf,
    window_size: usize,
) -> Result<(), GitError> {
    let (pack_tx, mut pack_rx) = mpsc::channel(1024);
    let (idx_tx, mut idx_rx) = mpsc::channel(1024);
    let mut pack_encoder = PackEncoder::new_with_idx(object_number, window_size, pack_tx, idx_tx);

    // timestamp for temp filename
    let now = Utc::now();
    let timestamp = now.format("%Y%m%d%H%M%S%.3f").to_string(); // 例如 20251209235959.123
    let tmp_path = output_dir.join(format!("{}objects.pack.tmp", timestamp));
    let mut pack_file = File::create(&tmp_path).await?;

    let pack_writer = tokio::spawn(async move {
        while let Some(chunk) = pack_rx.recv().await {
            TokioAsyncWriteExt::write_all(&mut pack_file, &chunk).await?;
        }
        //pack_file.flush().await?;
        TokioAsyncWriteExt::flush(&mut pack_file).await?;
        Ok::<(), GitError>(())
    });

    pack_encoder.encode(raw_entries_rx).await?;

    // 等待 pack 写入完成
    let pack_write_result = pack_writer
        .await
        .map_err(|e| GitError::PackEncodeError(format!("pack writer task join error: {e}")))?;
    pack_write_result?;

    let final_pack_name =
        output_dir.join(format!("pack-{}.pack", pack_encoder.final_hash.unwrap()));
    let final_idx_name = output_dir.join(format!("pack-{}.idx", pack_encoder.final_hash.unwrap()));
    tokio::fs::rename(tmp_path, &final_pack_name).await?;

    let mut idx_file = File::create(&final_idx_name).await?;
    let idx_writer = tokio::spawn(async move {
        while let Some(chunk) = idx_rx.recv().await {
            //idx_file.write_all(&chunk).await?;
            TokioAsyncWriteExt::write_all(&mut idx_file, &chunk).await?;
        }
        //idx_file.flush().await?;
        TokioAsyncWriteExt::flush(&mut idx_file).await?;
        Ok::<(), GitError>(())
    });

    //build idx
    pack_encoder.encode_idx_file().await?;

    let idx_write_result = idx_writer
        .await
        .map_err(|e| GitError::PackEncodeError(format!("idx writer task join error: {e}")))?;
    idx_write_result?;

    Ok(())
}

/// Encode header of pack file (12 byte)<br>
/// Content: 'PACK', Version(2), number of objects
fn encode_header(object_number: usize) -> Vec<u8> {
    let mut result: Vec<u8> = vec![
        b'P', b'A', b'C', b'K', // The logotype of the Pack File
        0, 0, 0, 2, // generates version 2 only.
    ];
    assert_ne!(object_number, 0); // guarantee self.number_of_objects!=0
    assert!(object_number <= u32::MAX as usize);
    //TODO: GitError:numbers of objects should < 4G ,
    result.append((object_number as u32).to_be_bytes().to_vec().as_mut()); // to 4 bytes (network byte order aka. big-endian)
    result
}

/// Encode offset of delta object
fn encode_offset(mut value: usize) -> Vec<u8> {
    assert_ne!(value, 0, "offset can't be zero");
    let mut bytes = Vec::new();

    bytes.push((value & 0x7F) as u8);
    value >>= 7;
    while value != 0 {
        value -= 1;
        let byte = (value & 0x7F) as u8 | 0x80; // set first bit one
        value >>= 7;
        bytes.push(byte);
    }
    bytes.reverse();
    bytes
}

/// Encode one object, and update the hash
/// @offset: offset of this object if it's a delta object. For other object, it's None
fn encode_one_object(entry: &Entry, offset: Option<usize>) -> Result<Vec<u8>, GitError> {
    // try encode as delta
    let obj_data = &entry.data;
    let obj_data_len = obj_data.len();
    let obj_type_number = entry.obj_type.to_pack_type_u8()?;

    let mut encoded_data = Vec::new();

    // **header** encoding
    let mut header_data = vec![(0x80 | (obj_type_number << 4)) + (obj_data_len & 0x0f) as u8];
    let mut size = obj_data_len >> 4; // 4 bit has been used in first byte
    if size > 0 {
        while size > 0 {
            if size >> 7 > 0 {
                header_data.push((0x80 | size) as u8);
                size >>= 7;
            } else {
                header_data.push(size as u8);
                break;
            }
        }
    } else {
        header_data.push(0);
    }
    encoded_data.extend(header_data);

    // **offset** encoding
    if entry.obj_type == ObjectType::OffsetDelta || entry.obj_type == ObjectType::OffsetZstdelta {
        let offset_data = encode_offset(offset.unwrap());
        encoded_data.extend(offset_data);
    } else if entry.obj_type == ObjectType::HashDelta {
        unreachable!("unsupported type")
    }

    // **data** encoding, need zlib compress
    let mut inflate = ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    inflate
        .write_all(obj_data)
        .expect("zlib compress should never failed");
    inflate.flush().expect("zlib flush should never failed");
    let compressed_data = inflate.finish().expect("zlib compress should never failed");
    // self.write_all_and_update(&compressed_data).await;
    encoded_data.extend(compressed_data);
    Ok(encoded_data)
}

/// Magic sort function for entries
fn magic_sort(a: &MetaAttached<Entry, EntryMeta>, b: &MetaAttached<Entry, EntryMeta>) -> Ordering {
    let path_a = a.meta.file_path.as_ref();
    let path_b = b.meta.file_path.as_ref();

    // 1. Handle path existence: entries with paths sort first
    match (path_a, path_b) {
        (Some(pa), Some(pb)) => {
            let pa = Path::new(pa);
            let pb = Path::new(pb);

            // 1. Compare parent directory paths
            let dir_ord = pa.parent().cmp(&pb.parent());
            if dir_ord != Ordering::Equal {
                return dir_ord;
            }

            // 2. Compare filenames (natural sort)
            let name_a = pa.file_name().unwrap_or_default().to_string_lossy();
            let name_b = pb.file_name().unwrap_or_default().to_string_lossy();
            let name_ord = compare(&name_a, &name_b);
            if name_ord != Ordering::Equal {
                return name_ord;
            }
        }
        (Some(_), None) => return Ordering::Less, // entries with paths sort first
        (None, Some(_)) => return Ordering::Greater, // entries without paths sort last
        (None, None) => {}
    }

    let ord = b.inner.data.len().cmp(&a.inner.data.len());
    if ord != Ordering::Equal {
        return ord;
    }

    // fallback pointer order (newest first)
    (a as *const MetaAttached<Entry, EntryMeta>).cmp(&(b as *const MetaAttached<Entry, EntryMeta>))
}

/// Calculate hash of data
fn calc_hash(data: &[u8]) -> u64 {
    let mut hasher = AHasher::default();
    data.hash(&mut hasher);
    hasher.finish()
}

/// Cheap check if two byte slices are similar by comparing their hashes of the first 128 bytes.
fn cheap_similar(a: &[u8], b: &[u8]) -> bool {
    let k = a.len().min(b.len()).min(128);
    if k == 0 {
        return false;
    }
    calc_hash(&a[..k]) == calc_hash(&b[..k])
}

/// One bucket of pending pack entries, all of the same object type.
type EntryBucket = Vec<MetaAttached<Entry, EntryMeta>>;
/// Four buckets in `[commits, trees, blobs, tags]` order. The fixed ordering matters because
/// pack write-out iterates this tuple in place and the resulting byte order must not change.
type Buckets = (EntryBucket, EntryBucket, EntryBucket, EntryBucket);

impl PackEncoder {
    pub fn new(object_number: usize, window_size: usize, sender: mpsc::Sender<Vec<u8>>) -> Self {
        PackEncoder {
            object_number,
            window_size,
            process_index: 0,
            // window: VecDeque::with_capacity(window_size),
            pack_sender: Some(sender),
            idx_sender: None,
            idx_entries: None,
            inner_offset: 12, // start  after 12 bytes pack header(signature + version + object count).
            inner_hash: HashAlgorithm::new(), // introduce different hash algorithm
            final_hash: None,
            start_encoding: false,
        }
    }

    pub fn new_with_idx(
        object_number: usize,
        window_size: usize,
        pack_sender: mpsc::Sender<Vec<u8>>,
        idx_sender: mpsc::Sender<Vec<u8>>,
    ) -> Self {
        PackEncoder {
            //path: Some(path),
            object_number,
            window_size,
            process_index: 0,
            // window: VecDeque::with_capacity(window_size),
            pack_sender: Some(pack_sender),
            idx_sender: Some(idx_sender),
            idx_entries: None,
            inner_offset: 12, // start  after 12 bytes pack header(signature + version + object count).
            inner_hash: HashAlgorithm::new(), // introduce different hash algorithm
            final_hash: None,
            start_encoding: false,
        }
    }

    pub fn drop_sender(&mut self) {
        self.pack_sender.take(); // Take the sender out, dropping it
    }

    pub async fn send_data(&mut self, data: Vec<u8>) {
        if let Some(sender) = &self.pack_sender {
            sender.send(data).await.unwrap();
        }
    }

    /// Get the hash of the pack file. if the pack file is not finished, return None
    pub fn get_hash(&self) -> Option<ObjectHash> {
        self.final_hash
    }

    /// Encodes entries into a pack file with delta objects and outputs them through the specified writer.
    /// # Arguments
    /// - `rx` - A receiver channel (`mpsc::Receiver<Entry>`) from which entries to be encoded are received.
    /// # Returns
    /// Returns `Ok(())` if encoding is successful, or a `GitError` in case of failure.
    /// - Returns a `GitError` if there is a failure during the encoding process.
    /// - Returns `PackEncodeError` if an encoding operation is already in progress.
    pub async fn encode(
        &mut self,
        entry_rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<(), GitError> {
        //self.inner_encode(entry_rx, false).await
        if self.window_size == 0 {
            self.parallel_encode(entry_rx).await
        } else {
            self.inner_encode(entry_rx, false).await
        }
    }

    /// Encode with zstdelta
    pub async fn encode_with_zstdelta(
        &mut self,
        entry_rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<(), GitError> {
        self.inner_encode(entry_rx, true).await
    }

    /// Delta selection heuristics are based on:
    ///   https://github.com/git/git/blob/master/Documentation/technical/pack-heuristics.adoc
    async fn inner_encode(
        &mut self,
        mut entry_rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
        enable_zstdelta: bool,
    ) -> Result<(), GitError> {
        self.write_pack_header().await;
        self.check_not_started()?;

        let mut buckets = Self::bucket_entries_by_type(&mut entry_rx).await?;
        Self::sort_buckets(&mut buckets);
        let (commits, trees, blobs, tags) = buckets;
        tracing::info!(
            "numbers :  commits: {:?} trees: {:?} blobs:{:?} tag :{:?}",
            commits.len(),
            trees.len(),
            blobs.len(),
            tags.len()
        );

        // parallel encoding vec with different object_type
        let (commit_results, tree_results, blob_results, tag_results) = tokio::try_join!(
            tokio::task::spawn_blocking(move || {
                Self::try_as_offset_delta(
                    commits
                        .into_iter()
                        .map(|entry_with_meta| entry_with_meta.inner)
                        .collect(),
                    10,
                    enable_zstdelta,
                )
            }),
            tokio::task::spawn_blocking(move || {
                Self::try_as_offset_delta(
                    trees
                        .into_iter()
                        .map(|entry_with_meta| entry_with_meta.inner)
                        .collect(),
                    10,
                    enable_zstdelta,
                )
            }),
            tokio::task::spawn_blocking(move || {
                Self::try_as_offset_delta(
                    blobs
                        .into_iter()
                        .map(|entry_with_meta| entry_with_meta.inner)
                        .collect(),
                    10,
                    enable_zstdelta,
                )
            }),
            tokio::task::spawn_blocking(move || {
                Self::try_as_offset_delta(
                    tags.into_iter()
                        .map(|entry_with_meta| entry_with_meta.inner)
                        .collect(),
                    10,
                    enable_zstdelta,
                )
            }),
        )
        .map_err(|e| GitError::PackEncodeError(format!("Task join error: {e}")))?;

        let all_res = vec![commit_results?, tree_results?, blob_results?, tag_results?];

        self.write_bucket_results(all_res).await;
        self.finalize_hash_and_drop().await;
        Ok(())
    }

    /// Emit the 12-byte pack header (`PACK` + version `2` + object count) and feed it into the
    /// running hash. Reused by both delta-window and parallel encode paths so the produced
    /// byte stream stays byte-for-byte identical between them.
    async fn write_pack_header(&mut self) {
        let head = encode_header(self.object_number);
        self.send_data(head.clone()).await;
        self.inner_hash.update(&head);
    }

    /// Re-entry guard: refuse to encode twice on the same encoder. Kept as a separate helper
    /// because both delta-window and parallel encode paths need the exact same guard.
    fn check_not_started(&mut self) -> Result<(), GitError> {
        if self.start_encoding {
            return Err(GitError::PackEncodeError(
                "encoding operation is already in progress".to_string(),
            ));
        }
        Ok(())
    }

    /// Drain the entry channel and split entries by `ObjectType` into the four buckets used by
    /// the delta-window pipeline. Returns `PackEncodeError` as soon as an unsupported (typically
    /// AI) object type appears, matching the original inline behaviour.
    async fn bucket_entries_by_type(
        entry_rx: &mut mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<Buckets, GitError> {
        let mut commits: EntryBucket = Vec::new();
        let mut trees: EntryBucket = Vec::new();
        let mut blobs: EntryBucket = Vec::new();
        let mut tags: EntryBucket = Vec::new();
        while let Some(entry) = entry_rx.recv().await {
            match entry.inner.obj_type {
                ObjectType::Commit => commits.push(entry),
                ObjectType::Tree => trees.push(entry),
                ObjectType::Blob => blobs.push(entry),
                ObjectType::Tag => tags.push(entry),
                _ => {
                    return Err(GitError::PackEncodeError(format!(
                        "object type `{}` is not supported by delta-window pack encoding",
                        entry.inner.obj_type
                    )));
                }
            }
        }
        Ok((commits, trees, blobs, tags))
    }

    /// Apply `magic_sort` in place to every bucket. The four-way ordering it produces is part of
    /// the pack file's binary identity, so this helper exists to make that contract explicit.
    fn sort_buckets(buckets: &mut Buckets) {
        buckets.0.sort_by(magic_sort);
        buckets.1.sort_by(magic_sort);
        buckets.2.sort_by(magic_sort);
        buckets.3.sort_by(magic_sort);
    }

    /// Write the per-bucket encoded objects to the pack stream and accumulate `idx_entries`.
    /// The outer iteration order over `all_res` (commits → trees → blobs → tags) is part of the
    /// pack's byte identity and must not change.
    async fn write_bucket_results(&mut self, mut all_res: Vec<Vec<(Vec<u8>, IndexEntry)>>) {
        let mut idx_entries = Vec::new();
        for res in &mut all_res {
            for data in res {
                data.1.offset = self.inner_offset as u64;
                self.write_all_and_update(&data.0).await;
                idx_entries.push(data.1.clone());
            }
        }
        self.idx_entries = Some(idx_entries);
    }

    /// Finalise the running hash, emit the trailing pack hash, and close the pack sender. Used
    /// by both encode paths so finalisation never drifts between them.
    async fn finalize_hash_and_drop(&mut self) {
        let hash_result = self.inner_hash.clone().finalize();
        self.final_hash = Some(ObjectHash::from_bytes(&hash_result).unwrap());
        self.send_data(hash_result.to_vec()).await;
        self.drop_sender();
    }

    /// Try to encode as delta using objects in window
    /// delta & zstdelta have been gathered here
    /// Refs: https://sapling-scm.com/docs/dev/internals/zstdelta/
    /// the sliding window was moved here
    /// # Returns
    /// - Return (Vec<Vec<u8>) if success make delta
    /// - Return (None) if didn't delta,
    fn try_as_offset_delta(
        mut bucket: Vec<Entry>,
        window_size: usize,
        enable_zstdelta: bool,
    ) -> Result<Vec<(Vec<u8>, IndexEntry)>, GitError> {
        let mut current_offset = 0usize;
        let mut window: VecDeque<(Entry, usize)> = VecDeque::with_capacity(window_size);
        let mut res: Vec<(Vec<u8>, IndexEntry)> = Vec::new();

        for entry in bucket.iter_mut() {
            let candidates = Self::score_delta_candidates(&window, entry);
            let best_base = Self::pick_best_base(candidates);

            let mut entry_for_window = entry.clone();

            let offset = best_base.map(|best_base| {
                let delta = if enable_zstdelta {
                    entry.obj_type = ObjectType::OffsetZstdelta;
                    zstdelta::diff(&best_base.0.data, &entry.data)
                        .map_err(|e| {
                            GitError::DeltaObjectError(format!("zstdelta diff failed: {e}"))
                        })
                        .unwrap()
                } else {
                    entry.obj_type = ObjectType::OffsetDelta;
                    delta::encode(&best_base.0.data, &entry.data)
                };
                entry.data = delta;
                entry.chain_len = best_base.0.chain_len + 1;
                current_offset - best_base.1
            });

            entry_for_window.chain_len = entry.chain_len;
            let obj_data = encode_one_object(entry, offset)?;
            window.push_back((entry_for_window, current_offset));
            if window.len() > window_size {
                window.pop_front();
            }
            res.push((obj_data.clone(), IndexEntry::new(entry, 0)));
            current_offset += obj_data.len();
        }
        Ok(res)
    }

    /// Score every entry in the delta `window` against `entry` and return the subset that
    /// passes the type / chain / size / cheap-similar / `MIN_DELTA_RATE` filters along with
    /// the heuristic encode rate.
    ///
    /// Extracted from `try_as_offset_delta` so the filter + scoring stage can be unit-tested
    /// in isolation. The filter cascade, similarity threshold (`0.5`), and the
    /// `heuristic_encode_rate_parallel` / `encode_rate` selection (64-byte cutoff) must match
    /// the original inline logic byte-for-byte — any change would shift which entries become
    /// delta bases and thus mutate the pack stream.
    fn score_delta_candidates<'a>(
        window: &'a VecDeque<(Entry, usize)>,
        entry: &Entry,
    ) -> Vec<(f64, &'a (Entry, usize))> {
        window
            .par_iter()
            .with_min_len(3)
            .filter_map(|try_base| {
                if try_base.0.obj_type != entry.obj_type {
                    return None;
                }

                if try_base.0.chain_len >= MAX_CHAIN_LEN {
                    return None;
                }

                if try_base.0.hash == entry.hash {
                    return None;
                }

                let sym_ratio = (try_base.0.data.len().min(entry.data.len()) as f64)
                    / (try_base.0.data.len().max(entry.data.len()) as f64);
                if sym_ratio < 0.5 {
                    return None;
                }

                if !cheap_similar(&try_base.0.data, &entry.data) {
                    return None;
                }

                let rate = if (try_base.0.data.len() + entry.data.len()) / 2 > 64 {
                    delta::heuristic_encode_rate_parallel(&try_base.0.data, &entry.data)
                } else {
                    delta::encode_rate(&try_base.0.data, &entry.data)
                };

                if rate > MIN_DELTA_RATE {
                    Some((rate, try_base))
                } else {
                    None
                }
            })
            .collect()
    }

    /// Choose the best delta base from a candidate list using the original tie-break rule:
    /// prefer the higher `rate`; when two candidates are within `tie_epsilon = 0.15` of each
    /// other, prefer the one with the longer existing chain (so cold entries become bases for
    /// later objects more often).
    ///
    /// Extracted so the tie-break can be exercised independently. Must preserve the exact
    /// thresholds and the "first candidate wins" seed behaviour, because changing them would
    /// alter which base is picked and therefore the pack byte stream.
    fn pick_best_base(candidates: Vec<(f64, &(Entry, usize))>) -> Option<&(Entry, usize)> {
        let mut best_base: Option<&(Entry, usize)> = None;
        let mut best_rate: f64 = 0.0;
        let tie_epsilon: f64 = 0.15;

        for (rate, try_base) in candidates {
            match best_base {
                None => {
                    best_rate = rate;
                    best_base = Some(try_base);
                }
                Some(best_base_ref) => {
                    let is_better = if rate > best_rate + tie_epsilon {
                        true
                    } else if (rate - best_rate).abs() <= tie_epsilon {
                        try_base.0.chain_len > best_base_ref.0.chain_len
                    } else {
                        false
                    };

                    if is_better {
                        best_rate = rate;
                        best_base = Some(try_base);
                    }
                }
            }
        }
        best_base
    }

    /// Parallel encode with rayon, only works when window_size == 0 (no delta)
    pub async fn parallel_encode(
        &mut self,
        mut entry_rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<(), GitError> {
        if self.window_size != 0 {
            return Err(GitError::PackEncodeError(
                "parallel encode only works when window_size == 0".to_string(),
            ));
        }

        self.write_pack_header().await;
        self.check_not_started()?;

        let mut idx_entries = Vec::new();
        let batch_size = usize::max(1000, entry_rx.max_capacity() / 10); // A temporary value, not optimized
        tracing::info!("encode with batch size: {}", batch_size);
        loop {
            let mut batch_entries = Vec::with_capacity(batch_size);
            time_it!("parallel encode: receive batch", {
                for _ in 0..batch_size {
                    match entry_rx.recv().await {
                        Some(entry) => {
                            if entry.inner.obj_type.is_ai_object() {
                                return Err(GitError::PackEncodeError(format!(
                                    "AI object type `{}` cannot be encoded in a pack file",
                                    entry.inner.obj_type
                                )));
                            }
                            batch_entries.push(entry.inner);
                            self.process_index += 1;
                        }
                        None => break,
                    }
                }
            });

            if batch_entries.is_empty() {
                break;
            }

            // use `collect` will return result in order, refs: https://github.com/rayon-rs/rayon/issues/551#issuecomment-371657900
            let batch_result: Vec<Result<(Vec<u8>, IndexEntry), GitError>> =
                time_it!("parallel encode: encode batch", {
                    batch_entries
                        .par_iter()
                        .map(|entry| {
                            encode_one_object(entry, None)
                                .map(|encoded| (encoded, IndexEntry::new(entry, 0)))
                        })
                        .collect()
                });

            time_it!("parallel encode: write batch", {
                for obj_data in batch_result {
                    let mut obj_data = obj_data?;
                    obj_data.1.offset = self.inner_offset as u64;
                    self.write_all_and_update(&obj_data.0).await;
                    idx_entries.push(obj_data.1);
                }
            });
        }

        tracing::debug!("parallel encode idx entries: {:?}", idx_entries.len());
        if self.process_index != self.object_number {
            panic!(
                "not all objects are encoded, process:{}, total:{}",
                self.process_index, self.object_number
            );
        }

        self.idx_entries = Some(idx_entries);
        self.finalize_hash_and_drop().await;
        Ok(())
    }

    /// Write data to writer and update hash & offset
    async fn write_all_and_update(&mut self, data: &[u8]) {
        self.inner_hash.update(data);
        self.inner_offset += data.len();
        self.send_data(data.to_vec()).await;
    }

    async fn generate_idx_file(&mut self) -> Result<(), GitError> {
        let final_hash = self.final_hash
            .ok_or(GitError::PackEncodeError("final_hash is missing,The pack file must be generated before the index file is produced.".into()))?;
        let idx_entries = self.idx_entries.clone().ok_or(GitError::PackEncodeError(
            "The pack file must be generated before the index file is produced.".into(),
        ))?;
        let mut idx_builder = IdxBuilder::new(
            self.object_number,
            self.idx_sender.clone().unwrap(),
            final_hash,
        );
        idx_builder.write_idx(idx_entries).await?;
        Ok(())
    }

    /// async version of encode, result data will be returned by JoinHandle.
    /// It will consume PackEncoder, so you can't use it after calling this function.
    /// when window_size = 0, it executes parallel_encode which retains stream transmission
    /// when window_size = 0,it executes encode which uses magic sort and delta.
    /// It seems that all other modules rely on this api
    pub async fn encode_async(
        mut self,
        rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<JoinHandle<()>, GitError> {
        Ok(tokio::spawn(async move {
            if self.window_size == 0 {
                self.parallel_encode(rx).await.unwrap()
            } else {
                self.encode(rx).await.unwrap()
            }
        }))
    }

    /// async version of encode_with_zstdelta, result data will be returned by JoinHandle.
    pub async fn encode_async_with_zstdelta(
        mut self,
        rx: mpsc::Receiver<MetaAttached<Entry, EntryMeta>>,
    ) -> Result<JoinHandle<()>, GitError> {
        Ok(tokio::spawn(async move {
            // Do not use parallel encode with zstdelta because it make no sense.
            self.encode_with_zstdelta(rx).await.unwrap()
        }))
    }

    /// Generate idx file after pack file has been generated
    pub async fn encode_idx_file(&mut self) -> Result<(), GitError> {
        if self.idx_sender.is_none() {
            return Err(GitError::PackEncodeError(String::from(
                "idx sender is none",
            )));
        }
        self.generate_idx_file().await?;
        // drop sender so downstream consumer can finish
        self.idx_sender.take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Cursor, path::PathBuf, sync::Arc, time::Instant};

    use tempfile::tempdir;
    use tokio::sync::Mutex;

    use super::*;
    use crate::{
        hash::{HashKind, ObjectHash, set_hash_kind_for_test},
        internal::{
            object::{blob::Blob, types::ObjectType},
            pack::{
                Pack,
                test_pack_download::{PackFileGuard, download_pack_file},
                tests::init_logger,
                utils::read_offset_encoding,
            },
        },
        time_it,
    };

    /// Check if the given data is a valid pack file format by attempting to decode it.
    fn check_format(data: &Vec<u8>) {
        // Use a smaller cap on 32-bit targets to avoid usize overflow.
        let max_pack_size_u64 = if cfg!(target_pointer_width = "64") {
            6u64 * 1024 * 1024 * 1024
        } else {
            2u64 * 1024 * 1024 * 1024
        };
        let max_pack_size = usize::try_from(max_pack_size_u64).unwrap_or_else(|_| {
            panic!(
                "internal assertion failed: pack size cap {} does not fit in usize on this \
                 target; this should be unreachable given the target_pointer_width configuration",
                max_pack_size_u64
            )
        });
        let mut p = Pack::new(
            None,
            Some(max_pack_size), // 6GB on 64-bit, 2GB on 32-bit
            Some(PathBuf::from("/tmp/.cache_temp")),
            true,
        );
        let mut reader = Cursor::new(data);
        tracing::debug!("start check format");
        p.decode(&mut reader, |_| {}, None::<fn(ObjectHash)>)
            .expect("pack file format error");
    }

    #[tokio::test]
    async fn test_pack_encoder() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        async fn encode_once(window_size: usize) -> Vec<u8> {
            let (tx, mut rx) = mpsc::channel(100);
            let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1);

            // make some different objects, or decode will fail
            let str_vec = vec!["hello, word", "hello, world.", "!", "123141251251"];
            let encoder = PackEncoder::new(str_vec.len(), window_size, tx);
            encoder.encode_async(entry_rx).await.unwrap();

            for str in str_vec {
                let blob = Blob::from_content(str);
                let entry: Entry = blob.into();
                entry_tx
                    .send(MetaAttached {
                        inner: entry,
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            // assert!(encoder.get_hash().is_some());
            let mut result = Vec::new();
            while let Some(chunk) = rx.recv().await {
                result.extend(chunk);
            }
            result
        }

        // without delta
        let pack_without_delta = encode_once(0).await;
        let pack_without_delta_size = pack_without_delta.len();
        check_format(&pack_without_delta);

        // with delta
        let pack_with_delta = encode_once(4).await;
        assert!(pack_with_delta.len() <= pack_without_delta_size);
        check_format(&pack_with_delta);
    }
    #[tokio::test]
    async fn test_pack_encoder_sha256() {
        let _guard = set_hash_kind_for_test(HashKind::Sha256);

        async fn encode_once(window_size: usize) -> Vec<u8> {
            let (tx, mut rx) = mpsc::channel(100);
            let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1);

            let str_vec = vec!["hello, word", "hello, world.", "!", "123141251251"];
            let encoder = PackEncoder::new(str_vec.len(), window_size, tx);
            encoder.encode_async(entry_rx).await.unwrap();

            for s in str_vec {
                let blob = Blob::from_content(s);
                let entry: Entry = blob.into();
                entry_tx
                    .send(MetaAttached {
                        inner: entry,
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);

            let mut result = Vec::new();
            while let Some(chunk) = rx.recv().await {
                result.extend(chunk);
            }
            result
        }

        // without delta
        let pack_without_delta = encode_once(0).await;
        let pack_without_delta_size = pack_without_delta.len();
        check_format(&pack_without_delta);

        // with delta
        let pack_with_delta = encode_once(4).await;
        assert!(pack_with_delta.len() <= pack_without_delta_size);
        check_format(&pack_with_delta);
    }

    #[tokio::test]
    async fn test_pack_encoder_rejects_unencodable_ai_type_parallel() {
        let (tx, _rx) = mpsc::channel(8);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1);
        let mut encoder = PackEncoder::new(1, 0, tx);

        let mut entry: Entry = Blob::from_content("ai").into();
        entry.obj_type = ObjectType::Task;
        entry_tx
            .send(MetaAttached {
                inner: entry,
                meta: EntryMeta::new(),
            })
            .await
            .expect("send entry");
        drop(entry_tx);

        let err = encoder
            .encode(entry_rx)
            .await
            .expect_err("must reject AI pack type");
        assert!(matches!(err, GitError::PackEncodeError(_)));
    }

    #[tokio::test]
    async fn test_pack_encoder_rejects_unencodable_ai_type_delta_window() {
        let (tx, _rx) = mpsc::channel(8);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1);
        let mut encoder = PackEncoder::new(1, 10, tx);

        let mut entry: Entry = Blob::from_content("ai").into();
        entry.obj_type = ObjectType::Task;
        entry_tx
            .send(MetaAttached {
                inner: entry,
                meta: EntryMeta::new(),
            })
            .await
            .expect("send entry");
        drop(entry_tx);

        let err = encoder
            .encode(entry_rx)
            .await
            .expect_err("must reject AI pack type");
        assert!(matches!(err, GitError::PackEncodeError(_)));
    }

    async fn get_entries_for_test() -> (Arc<Mutex<Vec<Entry>>>, PackFileGuard) {
        let (source, dl_guard) = download_pack_file("encode-test-sha1.pack");

        let mut p = Pack::new(None, None, Some(PathBuf::from("/tmp/.cache_temp")), true);

        let f = std::fs::File::open(&source).unwrap();
        tracing::info!("pack file size: {}", f.metadata().unwrap().len());
        let mut reader = std::io::BufReader::new(f);
        let entries = Arc::new(Mutex::new(Vec::new()));
        let entries_clone = entries.clone();
        p.decode(
            &mut reader,
            move |entry| {
                let mut entries = entries_clone.blocking_lock();
                entries.push(entry.inner);
            },
            None::<fn(ObjectHash)>,
        )
        .unwrap();
        assert_eq!(p.number, entries.lock().await.len());
        tracing::info!("total entries: {}", p.number);
        drop(p);

        (entries, dl_guard)
    }
    async fn get_entries_for_test_sha256() -> (Arc<Mutex<Vec<Entry>>>, PackFileGuard) {
        let (source, dl_guard) = download_pack_file("encode-test-sha256.pack");

        let mut p = Pack::new(None, None, Some(PathBuf::from("/tmp/.cache_temp")), true);

        let f = std::fs::File::open(&source).unwrap();
        tracing::info!("pack file size: {}", f.metadata().unwrap().len());
        let mut reader = std::io::BufReader::new(f);
        let entries = Arc::new(Mutex::new(Vec::new()));
        let entries_clone = entries.clone();
        p.decode(
            &mut reader,
            move |entry| {
                let mut entries = entries_clone.blocking_lock();
                entries.push(entry.inner);
            },
            None::<fn(ObjectHash)>,
        )
        .unwrap();
        assert_eq!(p.number, entries.lock().await.len());
        tracing::info!("total entries: {}", p.number);
        drop(p);

        (entries, dl_guard)
    }

    #[tokio::test]
    async fn test_pack_encoder_parallel_large_file() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();

        let start = Instant::now();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        // encode entries with parallel
        let (tx, mut rx) = mpsc::channel(1_000_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1_000_000);

        let mut encoder = PackEncoder::new(entries_number, 0, tx);
        tokio::spawn(async move {
            time_it!("test parallel encode", {
                encoder.parallel_encode(entry_rx).await.unwrap();
            });
        });

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", result.len());
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        // check format
        check_format(&result);
    }
    #[tokio::test]
    async fn test_pack_encoder_parallel_large_file_sha256() {
        let _guard = set_hash_kind_for_test(HashKind::Sha256);
        init_logger();

        let start = Instant::now();
        // use sha256 pack file for testing
        let (entries, _dl_guard) = get_entries_for_test_sha256().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let (tx, mut rx) = mpsc::channel(1_000_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(1_000_000);

        let mut encoder = PackEncoder::new(entries_number, 0, tx);
        tokio::spawn(async move {
            time_it!("test parallel encode sha256", {
                encoder.parallel_encode(entry_rx).await.unwrap();
            });
        });

        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("sha256 test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", result.len());
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        check_format(&result);
    }

    #[tokio::test]
    async fn test_pack_encoder_large_file() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();
        // encode entries
        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let mut encoder = PackEncoder::new(entries_number, 0, tx);
        tokio::spawn(async move {
            time_it!("test encode no parallel", {
                encoder.encode(entry_rx).await.unwrap();
            });
        });

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        // // only receive data
        // while (rx.recv().await).is_some() {
        //     // do nothing
        // }

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );
    }
    #[tokio::test]
    async fn test_pack_encoder_large_file_sha256() {
        let _guard = set_hash_kind_for_test(HashKind::Sha256);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test_sha256().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();
        // encode entries
        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let mut encoder = PackEncoder::new(entries_number, 0, tx);
        tokio::spawn(async move {
            time_it!("test encode no parallel sha256", {
                encoder.encode(entry_rx).await.unwrap();
            });
        });

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        // // only receive data
        // while (rx.recv().await).is_some() {
        //     // do nothing
        // }

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );
    }

    #[tokio::test]
    async fn test_pack_encoder_with_zstdelta() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();
        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let encoder = PackEncoder::new(entries_number, 10, tx);
        encoder.encode_async_with_zstdelta(entry_rx).await.unwrap();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );

        // check format
        check_format(&result);
    }
    #[tokio::test]
    async fn test_pack_encoder_with_zstdelta_sha256() {
        let _guard = set_hash_kind_for_test(HashKind::Sha256);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test_sha256().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();
        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let encoder = PackEncoder::new(entries_number, 10, tx);
        encoder.encode_async_with_zstdelta(entry_rx).await.unwrap();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );

        // check format
        check_format(&result);
    }

    #[test]
    fn test_encode_offset() {
        // let value = 11013;
        let value = 16389;

        let data = encode_offset(value);
        println!("{data:?}");
        let mut reader = Cursor::new(data);
        let (result, _) = read_offset_encoding(&mut reader).unwrap();
        println!("result: {result}");
        assert_eq!(result, value as u64);
    }

    #[tokio::test]
    async fn test_pack_encoder_large_file_with_delta() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let encoder = PackEncoder::new(entries_number, 10, tx);

        let start = Instant::now(); // 开始时间
        encoder.encode_async(entry_rx).await.unwrap();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );

        // check format
        check_format(&result);
    }
    #[tokio::test]
    async fn test_pack_encoder_large_file_with_delta_sha256() {
        let _guard = set_hash_kind_for_test(HashKind::Sha256);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test_sha256().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let (tx, mut rx) = mpsc::channel(100_000);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);

        let encoder = PackEncoder::new(entries_number, 10, tx);

        let start = Instant::now(); // 开始时间
        encoder.encode_async(entry_rx).await.unwrap();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        let mut result = Vec::new();
        while let Some(chunk) = rx.recv().await {
            result.extend(chunk);
        }

        let pack_size = result.len();
        let compression_rate = if total_original_size > 0 {
            1.0 - (pack_size as f64 / total_original_size as f64)
        } else {
            0.0
        };

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("new pack file size: {}", pack_size);
        tracing::info!("original total size: {}", total_original_size);
        tracing::info!("compression rate: {:.2}%", compression_rate * 100.0);
        tracing::info!(
            "space saved: {} bytes",
            total_original_size.saturating_sub(pack_size)
        );

        // check format
        check_format(&result);
    }

    #[tokio::test]
    async fn test_pack_encoder_output_to_files() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();

        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);
        // 自动创建临时目录，生命周期结束自动删除
        let dir = tempdir().unwrap();
        let path = dir.path();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        encode_and_output_to_files(entry_rx, entries_number, path.to_path_buf(), 0)
            .await
            .unwrap();

        // 验证临时目录下生成的 pack/idx 文件
        let mut pack_file = None;
        let mut idx_file = None;
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let file_name = entry.file_name();
            tracing::info!("file name: {:?}", file_name);
            let file_name = file_name.to_string_lossy();
            if file_name.ends_with(".pack") {
                pack_file = Some(entry.path());
            } else if file_name.ends_with(".idx") {
                idx_file = Some(entry.path());
            }
        }
        let pack_file = pack_file.expect("pack file not generated");
        let idx_file = idx_file.expect("idx file not generated");
        assert!(
            pack_file.metadata().unwrap().len() > 0,
            "pack file is empty"
        );
        assert!(idx_file.metadata().unwrap().len() > 0, "idx file is empty");

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("original total size: {}", total_original_size);
    }

    #[tokio::test]
    async fn test_pack_encoder_output_to_files_with_delta() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        init_logger();
        let (entries, _dl_guard) = get_entries_for_test().await;
        let entries_number = entries.lock().await.len();

        let total_original_size: usize = entries
            .lock()
            .await
            .iter()
            .map(|entry| entry.data.len())
            .sum();

        let start = Instant::now();

        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(100_000);
        // 自动创建临时目录，生命周期结束自动删除
        let dir = tempdir().unwrap();
        let path = dir.path();

        // spawn a task to send entries
        tokio::spawn(async move {
            let entries = entries.lock().await;
            for entry in entries.iter() {
                entry_tx
                    .send(MetaAttached {
                        inner: entry.clone(),
                        meta: EntryMeta::new(),
                    })
                    .await
                    .unwrap();
            }
            drop(entry_tx);
            tracing::info!("all entries sent");
        });

        encode_and_output_to_files(entry_rx, entries_number, path.to_path_buf(), 10)
            .await
            .unwrap();

        // 验证临时目录下生成的 pack/idx 文件
        let mut pack_file = None;
        let mut idx_file = None;
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let file_name = entry.file_name();
            tracing::info!("file name: {:?}", file_name);
            let file_name = file_name.to_string_lossy();
            if file_name.ends_with(".pack") {
                pack_file = Some(entry.path());
            } else if file_name.ends_with(".idx") {
                idx_file = Some(entry.path());
            }
        }
        let pack_file = pack_file.expect("pack file not generated");
        let idx_file = idx_file.expect("idx file not generated");
        assert!(
            pack_file.metadata().unwrap().len() > 0,
            "pack file is empty"
        );
        assert!(idx_file.metadata().unwrap().len() > 0, "idx file is empty");

        let duration = start.elapsed();
        tracing::info!("test executed in: {:.2?}", duration);
        tracing::info!("original total size: {}", total_original_size);
    }

    // ---------------------------------------------------------------------------------------
    // Unit tests for the helpers extracted from `inner_encode` and `try_as_offset_delta`.
    //
    // Why these exist: the original `inner_encode` (~125 LOC) and `try_as_offset_delta`
    // (~114 LOC) bundled 6 and 3 responsibilities respectively. The refactor split each
    // responsibility into a small helper so it can be reasoned about — and tested — in
    // isolation. The end-to-end `test_pack_encoder*` tests above still cover the integrated
    // behaviour; these tests pin the contracts of the new helpers so future edits cannot
    // silently change them.
    // ---------------------------------------------------------------------------------------

    fn make_test_entry_with(obj_type: ObjectType, data: Vec<u8>, chain_len: usize) -> Entry {
        // Caller is responsible for setting the thread-local hash kind via
        // `set_hash_kind_for_test` and holding the resulting guard.
        Entry {
            obj_type,
            hash: ObjectHash::new(&data),
            data,
            chain_len,
        }
    }

    fn make_meta(entry: Entry) -> MetaAttached<Entry, EntryMeta> {
        MetaAttached {
            inner: entry,
            meta: EntryMeta::new(),
        }
    }

    // --- A. helpers extracted from inner_encode --------------------------------------------

    #[tokio::test]
    async fn test_check_not_started_returns_err_when_already_started() {
        let (tx, _rx) = mpsc::channel(1);
        let mut encoder = PackEncoder::new(1, 0, tx);
        encoder.start_encoding = true;
        let err = encoder
            .check_not_started()
            .expect_err("must reject re-entry");
        assert!(matches!(err, GitError::PackEncodeError(_)));
    }

    #[tokio::test]
    async fn test_write_pack_header_emits_12_bytes_and_updates_hash() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (tx, mut rx) = mpsc::channel(4);
        let mut encoder = PackEncoder::new(4, 0, tx);

        encoder.write_pack_header().await;
        drop(encoder); // close sender so rx terminates

        let chunk = rx.recv().await.expect("header chunk");
        assert_eq!(chunk.len(), 12, "pack header must be exactly 12 bytes");
        assert_eq!(&chunk[..4], b"PACK", "must start with PACK magic");
        assert_eq!(
            &chunk[4..8],
            &[0, 0, 0, 2],
            "version must be 2 (big endian)"
        );
        assert_eq!(&chunk[8..12], &4u32.to_be_bytes(), "object count = 4");
    }

    #[tokio::test]
    async fn test_bucket_entries_by_type_separates_four_kinds() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (entry_tx, mut entry_rx) = mpsc::channel(8);

        // Send two of each known type plus check that order within each bucket is preserved.
        for (i, ty) in [
            ObjectType::Commit,
            ObjectType::Tree,
            ObjectType::Blob,
            ObjectType::Tag,
            ObjectType::Commit,
            ObjectType::Tree,
            ObjectType::Blob,
            ObjectType::Tag,
        ]
        .iter()
        .enumerate()
        {
            let entry = make_test_entry_with(*ty, format!("payload-{i}").into_bytes(), 0);
            entry_tx.send(make_meta(entry)).await.unwrap();
        }
        drop(entry_tx);

        let (commits, trees, blobs, tags) = PackEncoder::bucket_entries_by_type(&mut entry_rx)
            .await
            .expect("bucketing must succeed");
        assert_eq!(commits.len(), 2);
        assert_eq!(trees.len(), 2);
        assert_eq!(blobs.len(), 2);
        assert_eq!(tags.len(), 2);
        // first commit was index 0, second commit was index 4 — ordering inside the bucket
        // must follow channel arrival order so downstream `magic_sort` sees a stable input.
        assert_eq!(commits[0].inner.data, b"payload-0");
        assert_eq!(commits[1].inner.data, b"payload-4");
    }

    #[tokio::test]
    async fn test_bucket_entries_by_type_rejects_ai_object() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (entry_tx, mut entry_rx) = mpsc::channel(2);

        let entry = make_test_entry_with(ObjectType::Task, b"ai-task".to_vec(), 0);
        entry_tx.send(make_meta(entry)).await.unwrap();
        drop(entry_tx);

        let err = PackEncoder::bucket_entries_by_type(&mut entry_rx)
            .await
            .expect_err("must reject AI object");
        assert!(matches!(err, GitError::PackEncodeError(_)));
    }

    #[tokio::test]
    async fn test_sort_buckets_uses_magic_sort_ordering_by_size() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        // Two blob entries without file paths: `magic_sort` falls through to ordering by
        // descending data length, so the longer payload must sort first.
        let short = make_meta(make_test_entry_with(ObjectType::Blob, b"aa".to_vec(), 0));
        let long = make_meta(make_test_entry_with(
            ObjectType::Blob,
            b"aaaaaaaaaa".to_vec(),
            0,
        ));
        let mut buckets: Buckets = (Vec::new(), Vec::new(), vec![short, long], Vec::new());
        PackEncoder::sort_buckets(&mut buckets);
        assert_eq!(buckets.2[0].inner.data.len(), 10, "longer blob first");
        assert_eq!(buckets.2[1].inner.data.len(), 2);
    }

    #[tokio::test]
    async fn test_write_bucket_results_and_finalize_empty_input() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (tx, mut rx) = mpsc::channel(4);
        // `encode_header` asserts object_number != 0, so pick 1 even though we feed empty
        // buckets — the assertion is unrelated to what `write_bucket_results` does.
        let mut encoder = PackEncoder::new(1, 10, tx);

        // Simulate: write_pack_header already ran (so the running hash is seeded), then we
        // feed an empty result vec, then finalise.
        encoder.write_pack_header().await;
        encoder
            .write_bucket_results(vec![Vec::new(), Vec::new(), Vec::new(), Vec::new()])
            .await;
        encoder.finalize_hash_and_drop().await;

        assert!(encoder.final_hash.is_some(), "final hash must be computed");
        assert_eq!(
            encoder.idx_entries.as_ref().unwrap().len(),
            0,
            "idx must be empty for empty input"
        );

        // Two chunks should have arrived: the 12-byte header and the trailing hash.
        let header = rx.recv().await.expect("header chunk");
        assert_eq!(header.len(), 12);
        let trailer = rx.recv().await.expect("trailing hash chunk");
        assert!(
            trailer.len() == 20 || trailer.len() == 32,
            "trailer must be the pack hash (sha1=20 or sha256=32)"
        );
        // pack_sender must have been dropped: rx now returns None.
        assert!(rx.recv().await.is_none(), "sender must be dropped");
    }

    #[tokio::test]
    async fn test_write_bucket_results_accumulates_offset_and_idx() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (tx, mut rx) = mpsc::channel(8);
        let mut encoder = PackEncoder::new(1, 10, tx);

        encoder.write_pack_header().await;
        let offset_after_header = encoder.inner_offset;
        assert_eq!(offset_after_header, 12, "encoder seeds offset past header");

        // Two pre-encoded fake objects of known sizes.
        let entry = make_test_entry_with(ObjectType::Blob, b"hello".to_vec(), 0);
        let blob1 = (vec![0xAAu8; 7], IndexEntry::new(&entry, 0));
        let blob2 = (vec![0xBBu8; 11], IndexEntry::new(&entry, 0));

        encoder
            .write_bucket_results(vec![vec![blob1.clone(), blob2.clone()]])
            .await;

        assert_eq!(
            encoder.inner_offset,
            12 + 7 + 11,
            "inner_offset must accumulate header + every written chunk"
        );
        let idx = encoder.idx_entries.as_ref().unwrap();
        assert_eq!(idx.len(), 2);
        // First object's idx offset must equal the offset *before* its bytes were written
        // (i.e. just after the header). This is what makes the .idx point at the right byte.
        assert_eq!(idx[0].offset, 12);
        assert_eq!(idx[1].offset, 12 + 7);

        // Drop encoder so receiver terminates, then check what was sent.
        drop(encoder);
        let mut seen: Vec<u8> = Vec::new();
        while let Some(chunk) = rx.recv().await {
            seen.extend(chunk);
        }
        // header (12) + blob1 (7) + blob2 (11) = 30 bytes
        assert_eq!(seen.len(), 12 + 7 + 11);
        assert_eq!(&seen[12..19], &[0xAA; 7]);
        assert_eq!(&seen[19..30], &[0xBB; 11]);
    }

    #[tokio::test]
    async fn test_finalize_hash_and_drop_emits_hash_and_closes_sender() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (tx, mut rx) = mpsc::channel(2);
        let mut encoder = PackEncoder::new(1, 0, tx);

        encoder.finalize_hash_and_drop().await;
        assert!(encoder.final_hash.is_some());

        let trailer = rx.recv().await.expect("trailer");
        assert_eq!(trailer.len(), 20, "sha1 trailer must be 20 bytes");
        assert!(rx.recv().await.is_none(), "sender must be dropped");
    }

    // --- B. helpers extracted from try_as_offset_delta -------------------------------------

    #[test]
    fn test_score_delta_candidates_filters_by_type_and_chain() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        // The query entry: a Blob with 200 bytes of `a`.
        let query = make_test_entry_with(ObjectType::Blob, vec![b'a'; 200], 0);

        // Build a window with four bases:
        //   - same type & data: chain_len = 0  → should pass all filters and become candidate
        //   - same type & data: chain_len = MAX_CHAIN_LEN → filtered out (chain too long)
        //   - different type  : filtered out by type check
        //   - identical hash  : filtered out by hash check
        let base_pass = make_test_entry_with(ObjectType::Blob, vec![b'a'; 200], 0);
        let mut base_pass_unique_hash = base_pass.clone();
        // Tweak data slightly so its hash differs from the query but cheap_similar still
        // matches (first 128 bytes identical).
        base_pass_unique_hash.data[150] = b'A';
        base_pass_unique_hash.hash = ObjectHash::new(&base_pass_unique_hash.data);

        let base_chain_too_long = Entry {
            chain_len: MAX_CHAIN_LEN,
            ..base_pass_unique_hash.clone()
        };

        let base_wrong_type = make_test_entry_with(ObjectType::Tree, vec![b'a'; 200], 0);

        let base_same_hash = query.clone(); // same hash as query

        let mut window: VecDeque<(Entry, usize)> = VecDeque::new();
        window.push_back((base_pass_unique_hash, 0));
        window.push_back((base_chain_too_long, 100));
        window.push_back((base_wrong_type, 200));
        window.push_back((base_same_hash, 300));

        let candidates = PackEncoder::score_delta_candidates(&window, &query);
        // The pass candidate sits at offset 0; the three filtered ones sit at 100/200/300.
        // Whether the pass candidate ultimately survives the rate threshold depends on the
        // heuristic encoder's output, which we don't pin here. What this test pins is the
        // three structural filters: type, chain, hash. None of the filtered offsets may
        // appear in the result.
        let offsets: Vec<usize> = candidates.iter().map(|(_, base)| base.1).collect();
        assert!(
            !offsets.contains(&100),
            "candidate with chain_len = MAX_CHAIN_LEN must be filtered"
        );
        assert!(
            !offsets.contains(&200),
            "candidate with different obj_type must be filtered"
        );
        assert!(
            !offsets.contains(&300),
            "candidate with identical hash must be filtered"
        );
        assert!(
            candidates.len() <= 1,
            "after the three filters, at most one candidate (the pass one) may remain"
        );
    }

    #[test]
    fn test_score_delta_candidates_filters_by_size_ratio() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        // Query is 400 bytes, base is 100 bytes → sym_ratio = 100/400 = 0.25 < 0.5 → filtered.
        let query = make_test_entry_with(ObjectType::Blob, vec![b'x'; 400], 0);
        let base_too_small = make_test_entry_with(ObjectType::Blob, vec![b'x'; 100], 0);

        let mut window: VecDeque<(Entry, usize)> = VecDeque::new();
        window.push_back((base_too_small, 0));

        let candidates = PackEncoder::score_delta_candidates(&window, &query);
        assert_eq!(
            candidates.len(),
            0,
            "size-ratio filter must drop this candidate"
        );
    }

    #[test]
    fn test_pick_best_base_returns_none_for_empty() {
        let candidates: Vec<(f64, &(Entry, usize))> = Vec::new();
        assert!(PackEncoder::pick_best_base(candidates).is_none());
    }

    #[test]
    fn test_pick_best_base_uses_rate_then_chain_len() {
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        // Two candidates whose rates differ by more than `tie_epsilon = 0.15`:
        // the higher rate must win regardless of chain_len.
        let a = (make_test_entry_with(ObjectType::Blob, b"a".to_vec(), 10), 0);
        let b = (make_test_entry_with(ObjectType::Blob, b"b".to_vec(), 0), 1);
        let candidates = vec![(0.60, &a), (0.90, &b)];
        let picked = PackEncoder::pick_best_base(candidates).unwrap();
        assert_eq!(picked.1, 1, "higher rate wins outside tie band");

        // Two candidates whose rates are within `tie_epsilon`: longer chain_len must win.
        let c = (
            make_test_entry_with(ObjectType::Blob, b"c".to_vec(), 5),
            100,
        );
        let d = (
            make_test_entry_with(ObjectType::Blob, b"d".to_vec(), 12),
            200,
        );
        let candidates = vec![(0.70, &c), (0.75, &d)];
        let picked = PackEncoder::pick_best_base(candidates).unwrap();
        assert_eq!(
            picked.1, 200,
            "within tie band, longer existing chain wins (the chain_len=12 base)"
        );
    }

    // --- C. End-to-end regression: refactor must not change pack format -------------------

    #[tokio::test]
    async fn test_inner_encode_refactor_produces_valid_pack_with_delta() {
        // Smoke test that the assembled inner_encode (now delegating to 6 helpers) still
        // produces a pack that `check_format` can decode. This is in addition to the larger
        // `test_pack_encoder_*` tests above; it gives a fast feedback signal during edits to
        // any individual helper.
        let _guard = set_hash_kind_for_test(HashKind::Sha1);
        let (tx, mut rx) = mpsc::channel(64);
        let (entry_tx, entry_rx) = mpsc::channel::<MetaAttached<Entry, EntryMeta>>(8);

        let str_vec = vec!["abcdefghij", "abcdefghi!", "abcdefghj!", "totally other"];
        let mut encoder = PackEncoder::new(str_vec.len(), 4, tx);

        let handle = tokio::spawn(async move { encoder.encode(entry_rx).await.unwrap() });
        for s in &str_vec {
            let blob = Blob::from_content(s);
            let entry: Entry = blob.into();
            entry_tx.send(make_meta(entry)).await.unwrap();
        }
        drop(entry_tx);
        handle.await.unwrap();

        let mut pack = Vec::new();
        while let Some(chunk) = rx.recv().await {
            pack.extend(chunk);
        }
        check_format(&pack);
    }
}
