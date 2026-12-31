use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::SystemTime,
};

use clap::Parser;
use forebay::{
    VERSION,
    config::Config,
    encoder,
    server::{self, Server},
};
use tokio::{
    runtime::Runtime,
    signal::unix::{SignalKind, signal},
};

/// A caching reverse proxy.
#[derive(Parser)]
#[command(version = VERSION)]
struct Options {
    /// The configuration file.
    #[arg(long, value_name = "FILE", default_value = "/etc/forebay/forebay.toml")]
    config: PathBuf,
    /// Say whether forebay takes the configuration, and do nothing else.
    #[arg(long)]
    check: bool,
    /// Compress what standard input asks for. forebay runs itself with this.
    #[arg(long = encoder::OPTION, hide = true, exclusive = true)]
    compress: bool,
}

/// The size from which on glibc has a block of memory mapped on its own, and
/// unmapped when it is freed.
///
/// It is above the size of the buffers that hyper reads a body into, which today
/// grow to some 400 KiB. Below it a body that is passed would have each of them
/// mapped and unmapped, which costs much time of the kernel.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const MAPPED_BLOCK_SIZE: libc::c_int = 512 << 10;

/// How much freed memory glibc may keep at the end of each of its arenas, so
/// that the bound for all of them grows with their number.
///
/// With less, a large body costs more time of the kernel, one that is passed as
/// well as one that is sent from its file.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const MAX_KEPT_IN_ARENA: libc::c_int = 4 << 20;

fn main() -> ExitCode {
    let options = Options::parse();
    limit_unused_memory();
    if options.compress {
        return end(encoder::run());
    }
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        // Otherwise a failed write is told with `eprintln!`, which panics in
        // the middle of a response when standard error is what fails.
        .log_internal_errors(false)
        .init();
    let result = if options.check {
        server::check(&options.config)
    } else {
        let runtime = Runtime::new().expect("a runtime starts");
        let result = runtime.block_on(run(&options.config));
        // A name that is still being looked up does not hold up the exit.
        runtime.shutdown_background();
        result
    };
    end(result)
}

fn end(result: io::Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // `eprintln!` panics when standard error cannot be written.
            let _ = writeln!(io::stderr(), "forebay: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Has glibc give the memory of a form back to the system. When neither size is
/// set, it raises both as larger blocks are freed, up to 32 MiB and 64 MiB, and
/// keeps that much. This replaces what `MALLOC_MMAP_THRESHOLD_` and
/// `MALLOC_TRIM_THRESHOLD_` of the environment set.
fn limit_unused_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: the calls take two numbers each and no pointer, and no other thread
    // allocates yet.
    unsafe {
        libc::mallopt(libc::M_MMAP_THRESHOLD, MAPPED_BLOCK_SIZE);
        libc::mallopt(libc::M_TRIM_THRESHOLD, MAX_KEPT_IN_ARENA);
    }
}

async fn run(path: &Path) -> io::Result<()> {
    let socket = server::socket_of_systemd()?;
    // Before the file is read, so that no change of it is missed.
    let mut hangup = signal(SignalKind::hangup())?;
    let config = Config::load(path).map_err(io::Error::other)?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let clock = Arc::new(SystemTime::now);
    let encoder = Arc::new(encoder::start_process);
    let server = server::start(config, socket, clock, encoder).await?;
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            _ = hangup.recv() => reload(&server, path),
        }
    }
    server.shutdown().await;
    Ok(())
}

fn reload(server: &Server, path: &Path) {
    match server.reload(path) {
        Ok(()) => tracing::info!("took over {}", path.display()),
        Err(error) => tracing::error!("the configuration stays as it was: {error}"),
    }
}

#[cfg(all(test, target_os = "linux", target_env = "gnu"))]
mod tests {
    use super::*;

    /// How many more blocks are mapped on their own once one of `size` is
    /// allocated. It is freed again.
    fn mapped_for(size: usize) -> usize {
        // SAFETY: the block is freed once and is not used, and `mallinfo2` only
        // reads what the allocator knows.
        unsafe {
            let before = libc::mallinfo2().hblks;
            let block = libc::malloc(size);
            assert!(!block.is_null());
            let after = libc::mallinfo2().hblks;
            libc::free(block);
            after - before
        }
    }

    /// It is the one test of this binary, so none that allocates runs beside it.
    #[test]
    fn a_large_block_is_still_mapped_on_its_own_after_one_is_freed() {
        limit_unused_memory();
        assert_eq!(mapped_for(1 << 20), 1, "the first block");
        let second = mapped_for(1 << 20);
        assert_eq!(second, 1, "glibc has raised its threshold and keeps memory");
    }
}
