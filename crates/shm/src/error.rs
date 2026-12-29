use std::io;
use std::path::PathBuf;

/// An error of the shared memory, with the path it is about
#[derive(Debug, thiserror::Error)]
pub enum ShmError {
    #[error("shared memory: the instance {0:?} has 1 to 63 letters, digits, '-', '_' and '.'")]
    Instance(String),
    #[error("shared memory: instance {instance} runs already, in process {pid} ({})", path.display())]
    Running { instance: String, pid: i64, path: PathBuf },
    /// A system call failed: the text names the path
    #[error("shared memory: {0}")]
    Io(#[from] io::Error),
    /// A file that this program can't read as a segment
    #[error("{}: {why}", path.display())]
    Segment { path: PathBuf, why: String },
    #[error("shared memory: {text} is longer than {most} characters")]
    TooLong { text: String, most: usize },
}
