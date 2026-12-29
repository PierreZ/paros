//! The I/O of a node store, in pieces.
//!
//! A write of a store holds up to a whole batch of the node, tens of megabytes,
//! and takes many seconds on a slow disk. As one I/O it is one long silence: nobody
//! can tell the disk that works from the one that hangs. So [`Pieces`] moves at most
//! [`PIECE_BYTES`] in one I/O, and counts each one that ends in a
//! [`DiskProgress`]. The node reads that count while it waits
//! (`paros_journal::ports::LearnedStorage::progress`).
//!
//! A long read or write moves its first piece only, and says so in its answer, as
//! the contract of a file allows: the caller asks for the rest. A crash between two
//! pieces of a batch leaves a part of it, as a crash in one long write does.

use std::io;

use moonpool_core::{
    AlignedBuf, IoConstraints, LocalStorageFile, LocalStorageProvider, OpenOptions,
};
use paros_journal::ports::DiskProgress;

/// The most bytes of one read or write. A disk that moves a piece in less than the
/// time of `paros_journal::config::Tunables::repeated_beats` works. The piece is far
/// below what a slow disk moves in that time: a durable piece costs its bytes twice,
/// for the write and for its sync, and the other stores of the machine share the disk.
pub(super) const PIECE_BYTES: usize = 256 << 10;

/// What an I/O that moves no data counts for, such as a sync: one block.
const BLOCK_BYTES: u64 = 4 << 10;

/// A storage provider that moves its data in pieces ([module docs](self)).
#[derive(Clone, Debug)]
pub(super) struct Pieces<P> {
    inner: P,
    progress: DiskProgress,
}

impl<P> Pieces<P> {
    /// The provider `inner`, which moved nothing yet.
    pub(super) fn new(inner: P) -> Self {
        Self {
            inner,
            progress: DiskProgress::default(),
        }
    }

    /// What it moved, over all its files.
    pub(super) fn progress(&self) -> DiskProgress {
        self.progress.clone()
    }
}

/// A file of [`Pieces`].
#[derive(Debug)]
pub struct PiecesFile<F> {
    inner: F,
    progress: DiskProgress,
}

/// Counts an I/O that ended: `bytes` of data, one block at least. A failed one
/// counts nothing.
fn ended<R>(progress: &DiskProgress, bytes: usize, done: io::Result<R>) -> io::Result<R> {
    if done.is_ok() {
        progress.moved(u64::try_from(bytes).unwrap_or(u64::MAX).max(BLOCK_BYTES));
    }
    done
}

impl<P: LocalStorageProvider> LocalStorageProvider for Pieces<P> {
    type File = PiecesFile<P::File>;

    async fn open(&self, path: &str, options: OpenOptions) -> io::Result<Self::File> {
        let inner = ended(&self.progress, 0, self.inner.open(path, options).await)?;
        Ok(PiecesFile {
            inner,
            progress: self.progress(),
        })
    }

    async fn exists(&self, path: &str) -> io::Result<bool> {
        ended(&self.progress, 0, self.inner.exists(path).await)
    }

    async fn delete(&self, path: &str) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.delete(path).await)
    }

    async fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.rename(from, to).await)
    }

    async fn create_dir_all(&self, path: &str) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.create_dir_all(path).await)
    }

    async fn list_dir(&self, path: &str) -> io::Result<Vec<String>> {
        ended(&self.progress, 0, self.inner.list_dir(path).await)
    }

    async fn sync_dir(&self, path: &str) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.sync_dir(path).await)
    }
}

impl<F: LocalStorageFile> PiecesFile<F> {
    /// Counts an I/O of this file that moved the bytes that `done` names.
    fn moved(&self, done: io::Result<usize>) -> io::Result<usize> {
        let bytes = done.as_ref().copied().unwrap_or(0);
        ended(&self.progress, bytes, done)
    }

    /// The same for an I/O that gives its buffer back.
    fn moved_aligned(
        &self,
        done: io::Result<(usize, AlignedBuf)>,
    ) -> io::Result<(usize, AlignedBuf)> {
        let bytes = done.as_ref().map_or(0, |(bytes, _)| *bytes);
        ended(&self.progress, bytes, done)
    }
}

impl<F: LocalStorageFile> LocalStorageFile for PiecesFile<F> {
    async fn sync_all(&self) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.sync_all().await)
    }

    async fn sync_data(&self) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.sync_data().await)
    }

    fn constraints(&self) -> IoConstraints {
        self.inner.constraints()
    }

    fn is_direct_io(&self) -> bool {
        self.inner.is_direct_io()
    }

    async fn read_at(&self, offset: u64, buf: &mut [u8]) -> io::Result<usize> {
        let piece = buf.len().min(PIECE_BYTES);
        self.moved(self.inner.read_at(offset, &mut buf[..piece]).await)
    }

    async fn write_at(&self, offset: u64, buf: &[u8]) -> io::Result<usize> {
        let piece = buf.len().min(PIECE_BYTES);
        self.moved(self.inner.write_at(offset, &buf[..piece]).await)
    }

    async fn write_at_durable(&self, offset: u64, buf: &[u8]) -> io::Result<usize> {
        let piece = buf.len().min(PIECE_BYTES);
        self.moved(self.inner.write_at_durable(offset, &buf[..piece]).await)
    }

    async fn read_at_aligned(
        &self,
        offset: u64,
        mut buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        if buf.len() > PIECE_BYTES {
            let read = self.read_at(offset, buf.as_mut_slice()).await?;
            return Ok((read, buf));
        }
        self.moved_aligned(self.inner.read_at_aligned(offset, buf).await)
    }

    async fn write_at_aligned(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        if buf.len() > PIECE_BYTES {
            let written = self.write_at(offset, buf.as_slice()).await?;
            return Ok((written, buf));
        }
        self.moved_aligned(self.inner.write_at_aligned(offset, buf).await)
    }

    async fn write_at_durable_aligned(
        &self,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<(usize, AlignedBuf)> {
        if buf.len() > PIECE_BYTES {
            let written = self.write_at_durable(offset, buf.as_slice()).await?;
            return Ok((written, buf));
        }
        self.moved_aligned(self.inner.write_at_durable_aligned(offset, buf).await)
    }

    async fn size(&self) -> io::Result<u64> {
        ended(&self.progress, 0, self.inner.size().await)
    }

    async fn set_len(&self, size: u64) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.set_len(size).await)
    }

    async fn allocate(&self, len: u64) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.allocate(len).await)
    }

    async fn drop_cache(&self) -> io::Result<()> {
        ended(&self.progress, 0, self.inner.drop_cache().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use moonpool_core::TokioStorageProvider;

    /// A long write moves in pieces, and the count follows each one.
    #[tokio::test]
    async fn a_long_write_moves_one_piece_at_a_time() {
        let path = std::env::temp_dir().join(format!("paros-pieces-{}", std::process::id()));
        let pieces = Pieces::new(TokioStorageProvider::new());
        let progress = pieces.progress();
        let options = OpenOptions::new().read(true).write(true).create(true);
        let file = pieces
            .open(&path.to_string_lossy(), options)
            .await
            .expect("the file opens");
        let start = progress.bytes();
        let data = vec![7_u8; 2 * PIECE_BYTES + 5];
        let mut written = 0;
        for piece in [PIECE_BYTES, PIECE_BYTES, 5] {
            let at = u64::try_from(written).expect("fits");
            let moved = file.write_at(at, &data[written..]).await;
            assert_eq!(moved.expect("a healthy disk writes"), piece);
            written += piece;
            let counted = progress.bytes() - start;
            assert!(counted >= u64::try_from(written).expect("fits"));
        }
        let before = progress.bytes();
        file.sync_data().await.expect("a healthy disk syncs");
        assert_eq!(progress.bytes(), before + BLOCK_BYTES);
        std::fs::remove_file(&path).expect("the test removes its file");
    }
}
