//! Vortex columnar compression over the codec research corpus.
//!
//! Every top-level, non-nested column of every corpus Parquet file is read with arrow-rs, one block
//! per Parquet row group, imported into a canonical Vortex array and compressed with each arm's
//! BtrBlocks compressor. A row per column and arm gives the compressed size (sum of the blocks'
//! `nbytes`), the encode time and, with `--timed`, the time to canonicalize the compressed blocks,
//! validity included, after a serialize/deserialize round trip.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use anyhow::anyhow;
use anyhow::bail;
use arrow_array::Array;
use arrow_array::ArrayRef as ArrowArrayRef;
use arrow_schema::DataType;
use arrow_schema::FieldRef;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use vortex::VortexSessionDefault;
use vortex::editions::ComponentKind;
use vortex::editions::DEFAULT_PREVIEW_EDITION;
use vortex::editions::EditionSessionExt;
use vortex::editions::UNSTABLE;
use vortex_array::ArrayContext;
use vortex_array::ArrayId;
use vortex_array::ArrayRef;
use vortex_array::Canonical;
use vortex_array::CanonicalValidity;
use vortex_array::IntoArray;
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::serde::SerializeOptions;
use vortex_array::serde::SerializedArray;
use vortex_array::session::ArraySessionExt;
use vortex_array::stats::Stat;
use vortex_arrow::ArrowSessionExt;
use vortex_arrow::ExecuteArrowExt;
use vortex_btrblocks::BtrBlocksCompressor;
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_buffer::Alignment;
use vortex_buffer::ByteBuffer;
use vortex_buffer::ByteBufferMut;
use vortex_session::VortexSession;
use vortex_session::registry::ReadContext;
use vortex_utils::aliases::hash_set::HashSet;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const HEADER: &str = "dataset,table,column,arrow_type,rows,arm,bytes,encode_ns_row,decode_ns_row,open_ns_row,\
gather_50,gather_10,gather_1,gather_01,gather_001,error\n";

const GATHER_DENSITIES: [f64; 5] = [0.5, 0.1, 0.01, 0.001, 0.0001];

const USAGE: &str = "usage: vortex_lab --corpus DIR [--out FILE] [--tables GLOB[,GLOB...]] [--columns GLOB] \
[--jobs N] [--timed] [--cpus 0,8,...] [--min-ms MS] [--verify] [--editions bench|core] [--row-group N] \
[--arms vortex_default,vortex_compact]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Editions {
    /// `VortexSession::default()`: the newest frozen core edition, what the file writer emits by
    /// default.
    Core,
    /// Core plus the newest preview edition and the unstable edition, as vortex-bench's session
    /// (and so compress-bench) enables them.
    Bench,
}

struct Options {
    corpus: PathBuf,
    out: String,
    tables: Vec<glob::Pattern>,
    columns: glob::Pattern,
    jobs: usize,
    timed: bool,
    cpus: Vec<usize>,
    min_ms: f64,
    verify: bool,
    editions: Editions,
    row_group: usize,
    arms: Vec<String>,
}

fn parse_options() -> Result<Options> {
    let mut args = std::env::args().skip(1);
    let mut corpus = None;
    let mut out = "-".to_string();
    let mut tables = "*".to_string();
    let mut columns = "*".to_string();
    let mut jobs = 0;
    let mut timed = false;
    let mut cpus = Vec::new();
    let mut min_ms = 30.0;
    let mut verify = false;
    let mut editions = Editions::Bench;
    let mut row_group = 0;
    let mut arms = "vortex_default,vortex_compact".to_string();
    while let Some(arg) = args.next() {
        let mut value = || {
            args.next()
                .ok_or_else(|| anyhow!("{arg} needs a value\n{USAGE}"))
        };
        match arg.as_str() {
            "--corpus" => corpus = Some(PathBuf::from(value()?)),
            "--out" => out = value()?,
            "--tables" => tables = value()?,
            "--columns" => columns = value()?,
            "--jobs" => jobs = value()?.parse()?,
            "--timed" => timed = true,
            "--cpus" => {
                cpus = value()?
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(str::parse)
                    .collect::<Result<_, _>>()?
            }
            "--min-ms" => min_ms = value()?.parse()?,
            "--verify" => verify = true,
            "--editions" => {
                editions = match value()?.as_str() {
                    "core" => Editions::Core,
                    "bench" => Editions::Bench,
                    other => bail!("unknown --editions {other}\n{USAGE}"),
                }
            }
            "--row-group" => row_group = value()?.parse()?,
            "--arms" => arms = value()?,
            _ => bail!("unknown argument {arg}\n{USAGE}"),
        }
    }
    let corpus = corpus.ok_or_else(|| anyhow!("--corpus is required\n{USAGE}"))?;
    if jobs == 0 {
        jobs = if cpus.is_empty() {
            std::thread::available_parallelism().map_or(1, |n| n.get())
        } else {
            cpus.len()
        };
    }
    Ok(Options {
        corpus,
        out,
        tables: tables
            .split(',')
            .filter(|s| !s.is_empty())
            .map(glob::Pattern::new)
            .collect::<Result<_, _>>()?,
        columns: glob::Pattern::new(&columns)?,
        jobs,
        timed,
        cpus,
        min_ms,
        verify,
        editions,
        row_group,
        arms: arms
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect(),
    })
}

struct Arm {
    name: String,
    compressor: BtrBlocksCompressor,
}

struct Lab {
    opts: Options,
    session: VortexSession,
    arms: Vec<Arm>,
    /// The serialized array IDs the file writer could write: registered in the session and
    /// permitted by its enabled editions, sorted, as `vortex-file` seeds its array context.
    write_ids: Vec<ArrayId>,
    allowed_ids: HashSet<ArrayId>,
}

impl Lab {
    fn new(opts: Options) -> Result<Self> {
        let session = VortexSession::default();
        if opts.editions == Editions::Bench {
            session.enable_edition(DEFAULT_PREVIEW_EDITION)?;
            session.enable_edition(UNSTABLE)?;
        }
        let arms = opts
            .arms
            .iter()
            .map(|name| {
                let builder = BtrBlocksCompressorBuilder::from_session(&session);
                let compressor = match name.as_str() {
                    "vortex_default" => builder.build(),
                    "vortex_compact" => builder.with_compact().build(),
                    other => bail!("unknown arm {other}"),
                };
                Ok(Arm {
                    name: name.clone(),
                    compressor,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let registered: HashSet<ArrayId> = session
            .arrays()
            .registry()
            .read(|registry| registry.keys().copied().collect());
        let mut write_ids: Vec<ArrayId> = session
            .enabled_component_ids(ComponentKind::Array)
            .into_iter()
            .filter(|id| registered.contains(id))
            .collect();
        write_ids.sort();
        let allowed_ids = write_ids.iter().copied().collect();
        Ok(Self {
            opts,
            session,
            arms,
            write_ids,
            allowed_ids,
        })
    }

    /// Best of at least 3 runs and at least `--min-ms` of measured time (up to 200 runs) with
    /// `--timed`, else one run. `f` returns the nanoseconds it measured.
    fn best_ns(&self, mut f: impl FnMut() -> Result<f64>) -> Result<f64> {
        if !self.opts.timed {
            return f();
        }
        let mut best = f64::MAX;
        let mut total = 0.0;
        let mut reps = 0;
        while reps < 3 || (total < self.opts.min_ms * 1e6 && reps < 200) {
            let ns = f()?;
            best = best.min(ns);
            total += ns;
            reps += 1;
        }
        Ok(best)
    }

    /// Serializes `array` as the file writer would: an array context seeded with, and restricted
    /// to, the writable IDs.
    fn serialize_parts(&self, array: &ArrayRef, include_padding: bool) -> Result<Vec<ByteBuffer>> {
        let ctx = ArrayContext::new(self.write_ids.clone()).with_allowed_ids(self.allowed_ids.clone());
        Ok(array.serialize(
            &ctx,
            &self.session,
            &SerializeOptions {
                offset: 0,
                include_padding,
            },
        )?)
    }

    /// The serialized `array` with padding for zero-copy reads, aligned like a file segment.
    fn serialize(&self, array: &ArrayRef) -> Result<ByteBuffer> {
        let parts = self.serialize_parts(array, true)?;
        let alignment = parts
            .first()
            .map_or_else(|| Alignment::new(8), ByteBuffer::alignment);
        let mut blob =
            ByteBufferMut::with_capacity_aligned(parts.iter().map(ByteBuffer::len).sum(), alignment);
        for part in &parts {
            blob.extend_from_slice(part.as_slice());
        }
        Ok(blob.freeze())
    }

    /// The size of `array` serialized without padding: its buffers plus the flatbuffer with the
    /// encoding tree, metadata and cached statistics, which `nbytes` leaves out.
    fn serialized_len(&self, array: &ArrayRef) -> Result<u64> {
        Ok(self
            .serialize_parts(array, false)?
            .iter()
            .map(|part| part.len() as u64)
            .sum())
    }

    fn deserialize(&self, blob: &ByteBuffer, like: &ArrayRef) -> Result<ArrayRef> {
        Ok(SerializedArray::try_from(blob.clone())?.decode(
            like.dtype(),
            like.len(),
            &ReadContext::new(self.write_ids.clone()),
            &self.session,
        )?)
    }
}

struct FileInfo {
    dataset: String,
    table: String,
    path: PathBuf,
    meta: ArrowReaderMetadata,
}

struct Job {
    file: Arc<FileInfo>,
    column: usize,
    /// Uncompressed Parquet bytes of the column, to start the largest columns first.
    weight: i64,
}

fn is_nested(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(..)
        | DataType::Struct(_)
        | DataType::Map(..)
        | DataType::Union(..) => true,
        DataType::Dictionary(_, values) => is_nested(values),
        DataType::RunEndEncoded(_, values) => is_nested(values.data_type()),
        _ => false,
    }
}

fn find_parquet(dir: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in std::fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
        let path = entry?.path();
        if path.is_dir() {
            find_parquet(&path, files)?;
        } else if path.extension().is_some_and(|ext| ext == "parquet") {
            files.push(path);
        }
    }
    Ok(())
}

fn list_jobs(opts: &Options) -> Result<Vec<Job>> {
    let mut files = Vec::new();
    find_parquet(&opts.corpus, &mut files)?;
    files.sort();
    let mut jobs = Vec::new();
    for path in files {
        let name = |p: Option<&std::ffi::OsStr>| p.map(|s| s.to_string_lossy().into_owned()).unwrap_or_default();
        let dataset = name(path.parent().and_then(Path::file_name));
        let table = name(path.file_stem());
        let qualified = format!("{dataset}/{table}");
        if !opts.tables.iter().any(|glob| glob.matches(&qualified)) {
            continue;
        }
        let meta = match File::open(&path)
            .map_err(anyhow::Error::from)
            .and_then(|file| Ok(ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?))
        {
            Ok(meta) => meta,
            Err(e) => {
                eprintln!("vortex_lab: {}: {e:#}", path.display());
                continue;
            }
        };
        let mut weights = vec![0i64; meta.schema().fields().len()];
        for row_group in meta.metadata().row_groups() {
            for (leaf, chunk) in row_group.columns().iter().enumerate() {
                weights[meta.parquet_schema().get_column_root_idx(leaf)] += chunk.uncompressed_size();
            }
        }
        let info = Arc::new(FileInfo {
            dataset,
            table,
            path,
            meta,
        });
        for (column, field) in info.meta.schema().fields().iter().enumerate() {
            if is_nested(field.data_type()) || !opts.columns.matches(field.name()) {
                continue;
            }
            jobs.push(Job {
                file: Arc::clone(&info),
                column,
                weight: weights[column],
            });
        }
    }
    jobs.sort_by_key(|job| std::cmp::Reverse(job.weight));
    Ok(jobs)
}

fn concat(mut parts: Vec<ArrowArrayRef>) -> Result<Option<ArrowArrayRef>> {
    Ok(match parts.len() {
        0 => None,
        1 => parts.pop(),
        _ => {
            let refs: Vec<&dyn Array> = parts.iter().map(AsRef::as_ref).collect();
            Some(arrow_select::concat::concat(&refs)?)
        }
    })
}

/// The column as Arrow arrays, one per Parquet row group, or per `row_group` rows if it is set.
fn read_column(job: &Job, row_group: usize) -> Result<Vec<ArrowArrayRef>> {
    let info = &job.file;
    let file = File::open(&info.path)?;
    let mask = ProjectionMask::roots(info.meta.parquet_schema(), [job.column]);
    let metadata = info.meta.metadata();
    let mut blocks = Vec::new();
    for index in 0..metadata.num_row_groups() {
        let rows = usize::try_from(metadata.row_group(index).num_rows())?;
        if rows == 0 {
            continue;
        }
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(file.try_clone()?, info.meta.clone())
            .with_projection(mask.clone())
            .with_row_groups(vec![index])
            .with_batch_size(rows)
            .build()?;
        let parts = reader
            .map(|batch| Ok(Arc::clone(batch?.column(0))))
            .collect::<Result<Vec<_>>>()?;
        blocks.extend(concat(parts)?);
    }
    if row_group == 0 {
        return Ok(blocks);
    }
    let Some(all) = concat(blocks)? else {
        return Ok(Vec::new());
    };
    Ok((0..all.len())
        .step_by(row_group)
        .map(|start| all.slice(start, row_group.min(all.len() - start)))
        .collect())
}

fn clear_stats(array: &ArrayRef) {
    for stat in Stat::all() {
        array.statistics().clear(stat);
    }
    for child in array.children_iter() {
        clear_stats(child);
    }
}

struct Measured {
    bytes: u64,
    serialized: u64,
    encode_ns: f64,
    decode_ns: f64,
    open_ns: f64,
    gathers: [f64; GATHER_DENSITIES.len()],
}

/// Sorted row ids, each row kept with probability `density` (at least one), as the codec lab
/// draws them: Bernoulli at 1% and above, else a random set of `rows * density` rows.
fn gather_ids(rows: u64, density: f64) -> Vec<u64> {
    if rows == 0 {
        return Vec::new();
    }
    let mut state = (density * 1e9) as u64 + 7;
    let mut next = || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let mut ids = Vec::new();
    if density >= 0.01 {
        let threshold = (density * u64::MAX as f64) as u64;
        ids.extend((0..rows).filter(|_| next() < threshold));
    } else {
        let n = ((rows as f64 * density) as usize).max(1);
        let mut picked = std::collections::HashSet::new();
        while picked.len() < n {
            picked.insert(next() % rows);
        }
        ids.extend(picked);
        ids.sort_unstable();
    }
    if ids.is_empty() {
        ids.push(rows / 2);
    }
    ids
}

/// `ids` split by block: the touched blocks with their block-local row indices.
fn split_ids(ids: &[u64], blocks: &[ArrayRef]) -> Vec<(usize, ArrayRef)> {
    let mut out = Vec::new();
    let mut i = 0;
    let mut base = 0u64;
    for (index, block) in blocks.iter().enumerate() {
        let end = base + block.len() as u64;
        let mut local = Vec::new();
        while i < ids.len() && ids[i] < end {
            local.push(u32::try_from(ids[i] - base).expect("block rows fit u32"));
            i += 1;
        }
        if !local.is_empty() {
            out.push((index, PrimitiveArray::from_iter(local).into_array()));
        }
        base = end;
    }
    out
}

fn run_arm(lab: &Lab, arm: &Arm, field: &FieldRef, blocks: &[ArrayRef]) -> Result<Measured> {
    let mut ctx = lab.session.create_execution_ctx();
    let mut compressed: Option<Vec<ArrayRef>> = None;
    let encode_ns = lab.best_ns(|| {
        for block in blocks {
            clear_stats(block);
        }
        let start = Instant::now();
        let out = blocks
            .iter()
            .map(|block| arm.compressor.compress(block, &mut ctx))
            .collect::<Result<Vec<_>, _>>()?;
        let ns = start.elapsed().as_nanos() as f64;
        compressed.get_or_insert(out);
        Ok(ns)
    })?;
    let compressed = compressed.context("no encode run")?;
    let bytes = compressed.iter().map(ArrayRef::nbytes).sum();
    let mut serialized = 0;
    let mut blobs = Vec::with_capacity(compressed.len());
    for array in &compressed {
        serialized += lab.serialized_len(array).context("serialize")?;
        blobs.push(lab.serialize(array).context("serialize")?);
    }
    drop(compressed);

    let mut measured = Measured {
        bytes,
        serialized,
        encode_ns,
        decode_ns: 0.0,
        open_ns: 0.0,
        gathers: [0.0; GATHER_DENSITIES.len()],
    };
    if lab.opts.verify {
        for (index, (blob, block)) in blobs.iter().zip(blocks).enumerate() {
            let decoded = lab
                .deserialize(blob, block)?
                .execute::<Canonical>(&mut ctx)?
                .into_array();
            let want = block.clone().execute_arrow(Some(field.as_ref()), &mut ctx)?;
            let got = decoded.execute_arrow(Some(field.as_ref()), &mut ctx)?;
            if want.to_data() != got.to_data() {
                bail!("round trip mismatch in block {index}");
            }
        }
    }
    if lab.opts.timed {
        measured.decode_ns = lab.best_ns(|| {
            let fresh = blobs
                .iter()
                .zip(blocks)
                .map(|(blob, block)| lab.deserialize(blob, block))
                .collect::<Result<Vec<_>>>()?;
            let start = Instant::now();
            let mut out = Vec::with_capacity(fresh.len());
            for array in fresh {
                out.push(array.execute::<CanonicalValidity>(&mut ctx)?);
            }
            let ns = start.elapsed().as_nanos() as f64;
            drop(out);
            Ok(ns)
        })?;
        measured.open_ns = lab.best_ns(|| {
            let start = Instant::now();
            let fresh = blobs
                .iter()
                .zip(blocks)
                .map(|(blob, block)| lab.deserialize(blob, block))
                .collect::<Result<Vec<_>>>()?;
            let ns = start.elapsed().as_nanos() as f64;
            drop(fresh);
            Ok(ns)
        })?;
        let rows = blocks.iter().map(|block| block.len() as u64).sum();
        for (slot, density) in measured.gathers.iter_mut().zip(GATHER_DENSITIES) {
            let ids = gather_ids(rows, density);
            let takes = split_ids(&ids, blocks);
            if lab.opts.verify {
                for (index, indices) in &takes {
                    let want = blocks[*index]
                        .take(indices.clone())?
                        .execute_arrow(Some(field.as_ref()), &mut ctx)?;
                    let got = lab
                        .deserialize(&blobs[*index], &blocks[*index])?
                        .take(indices.clone())?
                        .execute_arrow(Some(field.as_ref()), &mut ctx)?;
                    if want.to_data() != got.to_data() {
                        bail!("take mismatch in block {index} at density {density}");
                    }
                }
            }
            *slot = lab.best_ns(|| {
                let start = Instant::now();
                let mut out = Vec::with_capacity(takes.len());
                for (index, indices) in &takes {
                    let array = lab.deserialize(&blobs[*index], &blocks[*index])?;
                    out.push(array.take(indices.clone())?.execute::<CanonicalValidity>(&mut ctx)?);
                }
                let ns = start.elapsed().as_nanos() as f64;
                drop(out);
                Ok(ns)
            })? / ids.len().max(1) as f64;
        }
    }
    Ok(measured)
}

/// Runs `f`, turning an error or a panic into a one-line message.
fn guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T, String> {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(panic) => Err(format!(
            "panic: {}",
            panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("?")
        )),
    }
    .map_err(|e: String| e.replace(['\n', '\r'], " "))
}

fn csv(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

#[derive(Default)]
struct ArmTotals {
    bytes: u64,
    serialized: u64,
    zero_byte_columns: usize,
    errors: usize,
}

#[derive(Default)]
struct Totals {
    columns: usize,
    canonical_bytes: u64,
    arms: BTreeMap<String, ArmTotals>,
}

fn run_job(lab: &Lab, job: &Job, totals: &Mutex<BTreeMap<String, Totals>>) -> String {
    let info = &job.file;
    let field = Arc::clone(&info.meta.schema().fields()[job.column]);
    let prefix = format!(
        "{},{},{},{},",
        csv(&info.dataset),
        csv(&info.table),
        csv(field.name()),
        csv(&field.data_type().to_string())
    );
    let loaded = guarded(|| {
        let mut ctx = lab.session.create_execution_ctx();
        read_column(job, lab.opts.row_group)?
            .into_iter()
            .map(|arrow| {
                let imported = lab.session.arrow().from_arrow_array(arrow, &field)?;
                Ok(imported.execute::<Canonical>(&mut ctx)?.into_array())
            })
            .collect::<Result<Vec<_>>>()
    });
    let mut lines = String::new();
    let mut results = Vec::new();
    let rows = match &loaded {
        Ok(blocks) => blocks.iter().map(ArrayRef::len).sum::<usize>(),
        Err(_) => usize::try_from(info.meta.metadata().file_metadata().num_rows()).unwrap_or(0),
    };
    let per_row = |ns: f64| ns / rows.max(1) as f64;
    for arm in &lab.arms {
        let result = match &loaded {
            Ok(blocks) => guarded(|| run_arm(lab, arm, &field, blocks)),
            Err(e) => Err(e.clone()),
        };
        let line = match &result {
            Ok(m) => format!(
                "{prefix}{rows},{},{},{:.3},{:.3},{:.3},{},\n",
                arm.name,
                m.bytes,
                per_row(m.encode_ns),
                per_row(m.decode_ns),
                per_row(m.open_ns),
                m.gathers.map(|ns| format!("{ns:.3}")).join(",")
            ),
            Err(e) => format!(
                "{prefix}{rows},{},0,0.000,0.000,0.000,{},{}\n",
                arm.name,
                ["0.000"; GATHER_DENSITIES.len()].join(","),
                csv(e)
            ),
        };
        lines.push_str(&line);
        results.push(result);
    }
    let mut totals = totals.lock().unwrap();
    let dataset = totals.entry(info.dataset.clone()).or_default();
    dataset.columns += 1;
    if let Ok(blocks) = &loaded {
        dataset.canonical_bytes += blocks.iter().map(ArrayRef::nbytes).sum::<u64>();
    }
    for (arm, result) in lab.arms.iter().zip(results) {
        let arm = dataset.arms.entry(arm.name.clone()).or_default();
        match result {
            Ok(m) => {
                arm.bytes += m.bytes;
                arm.serialized += m.serialized;
                arm.zero_byte_columns += usize::from(m.bytes == 0);
            }
            Err(_) => arm.errors += 1,
        }
    }
    lines
}

fn pin(cpu: usize) {
    // SAFETY: a zeroed cpu_set_t is a valid empty set, and sched_setaffinity reads it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        if libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) != 0 {
            eprintln!("vortex_lab: cannot pin to cpu {cpu}: {}", std::io::Error::last_os_error());
        }
    }
}

fn main() -> Result<()> {
    let started = Instant::now();
    let lab = Lab::new(parse_options()?)?;
    let jobs = list_jobs(&lab.opts)?;
    eprintln!(
        "vortex_lab: {} columns, arms {}, {} workers{}{}, editions {:?}: {}",
        jobs.len(),
        lab.opts.arms.join(","),
        lab.opts.jobs,
        if lab.opts.timed { ", timed" } else { "" },
        if lab.opts.verify { ", verify" } else { "" },
        lab.opts.editions,
        lab.session
            .enabled_editions()
            .editions()
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    );
    for arm in &lab.arms {
        eprintln!("vortex_lab: arm {} = {:?}", arm.name, arm.compressor.0);
    }

    let sink: Box<dyn Write + Send> = if lab.opts.out == "-" {
        Box::new(std::io::stdout())
    } else {
        Box::new(File::create(&lab.opts.out).with_context(|| format!("creating {}", lab.opts.out))?)
    };
    let out = Mutex::new(BufWriter::new(sink));
    out.lock().unwrap().write_all(HEADER.as_bytes())?;
    let totals = Mutex::new(BTreeMap::new());
    let next = AtomicUsize::new(0);
    let done = AtomicUsize::new(0);
    std::thread::scope(|scope| -> Result<()> {
        let mut workers = Vec::new();
        for worker in 0..lab.opts.jobs {
            let (lab, jobs, out, totals, next, done) = (&lab, &jobs, &out, &totals, &next, &done);
            workers.push(
                std::thread::Builder::new()
                    .name(format!("worker-{worker}"))
                    .stack_size(64 << 20)
                    .spawn_scoped(scope, move || -> Result<()> {
                        if !lab.opts.cpus.is_empty() {
                            pin(lab.opts.cpus[worker % lab.opts.cpus.len()]);
                        }
                        loop {
                            let index = next.fetch_add(1, Ordering::Relaxed);
                            let Some(job) = jobs.get(index) else {
                                return Ok(());
                            };
                            let lines = run_job(lab, job, totals);
                            {
                                let mut out = out.lock().unwrap();
                                out.write_all(lines.as_bytes())?;
                                out.flush()?;
                            }
                            let n = done.fetch_add(1, Ordering::Relaxed) + 1;
                            if n % 50 == 0 || n == jobs.len() {
                                eprintln!(
                                    "vortex_lab: {n}/{} columns, {:.0} s",
                                    jobs.len(),
                                    started.elapsed().as_secs_f64()
                                );
                            }
                        }
                    })?,
            );
        }
        for worker in workers {
            worker.join().map_err(|_| anyhow!("worker panicked"))??;
        }
        Ok(())
    })?;
    out.lock().unwrap().flush()?;

    for (dataset, t) in totals.lock().unwrap().iter() {
        let arms = t
            .arms
            .iter()
            .map(|(arm, a)| {
                format!(
                    "{arm} nbytes {} serialized {} ({} zero-nbytes columns, {} errors)",
                    a.bytes, a.serialized, a.zero_byte_columns, a.errors
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        eprintln!(
            "vortex_lab: total {dataset}: {} columns, canonical {} bytes; {arms}",
            t.columns, t.canonical_bytes
        );
    }
    eprintln!("vortex_lab: done in {:.1} s", started.elapsed().as_secs_f64());
    Ok(())
}
