use super::{Error, Result, finish};
use nix::fcntl::{FcntlArg, OFlag, fcntl};
use std::{fs::File, io::Read, os::fd::AsFd};
use tokio::{
    io::unix::AsyncFd,
    signal::unix::{SignalKind, signal},
    task::JoinHandle,
};
use weft_core::CancellationToken;

pub struct Shutdown {
    pub stop: CancellationToken,
    finish: CancellationToken,
    task: Option<JoinHandle<Result<()>>>,
}

impl Shutdown {
    pub fn start() -> Result<Self> {
        let mut interrupt =
            signal(SignalKind::interrupt()).map_err(|_| Error::new("CtrlC 观察初始化失败"))?;
        let mut input = Stdin::open()?;
        let stop = CancellationToken::new();
        let finish_signal = CancellationToken::new();
        let cancelled = stop.clone();
        let completed = finish_signal.clone();
        let task = tokio::spawn(async move {
            let result = tokio::select! {
                _ = completed.cancelled() => Ok(()),
                value = interrupt.recv() => value.ok_or_else(|| Error::new("CtrlC 观察意外结束")),
                result = input.eof() => result,
            };
            cancelled.cancel();
            finish(result, input.restore())
        });
        Ok(Self {
            stop,
            finish: finish_signal,
            task: Some(task),
        })
    }

    pub async fn finish(mut self) -> Result<()> {
        self.finish.cancel();
        self.task
            .take()
            .ok_or_else(|| Error::new("退出观察已消费"))?
            .await
            .map_err(|_| Error::new("退出观察 join 失败"))?
    }
}

impl Drop for Shutdown {
    fn drop(&mut self) {
        self.stop.cancel();
        self.finish.cancel();
    }
}

/// Avoid Tokio's blocking stdin worker, which cannot be joined on CtrlC while a
/// parent still holds the pipe open. Reads here are nonblocking and realm-owned.
struct Stdin {
    file: File,
    flags: OFlag,
    restored: bool,
}

impl Stdin {
    fn open() -> Result<Self> {
        let fd = std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .map_err(|_| Error::new("无法借用 stdin"))?;
        let file = File::from(fd);
        let flags = OFlag::from_bits_truncate(
            fcntl(&file, FcntlArg::F_GETFL).map_err(|_| Error::new("无法读取 stdin 标志"))?,
        );
        fcntl(&file, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK))
            .map_err(|_| Error::new("无法设置非阻塞 stdin"))?;
        Ok(Self {
            file,
            flags,
            restored: false,
        })
    }

    async fn eof(&self) -> Result<()> {
        let mut bytes = [0; 1024];
        // Regular files and /dev/null may not be registerable with epoll/kqueue;
        // their immediate nonblocking EOF is handled before registration.
        loop {
            match (&self.file).read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(_) => tokio::task::yield_now().await,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => return Err(Error::new("stdin 读取失败")),
            }
        }
        #[allow(deprecated)]
        let input =
            AsyncFd::new(self.file.as_fd()).map_err(|_| Error::new("stdin 事件注册失败"))?;
        loop {
            let mut ready = input
                .readable()
                .await
                .map_err(|_| Error::new("stdin 事件等待失败"))?;
            match ready.try_io(|_| (&self.file).read(&mut bytes)) {
                Ok(Ok(0)) => return Ok(()),
                Ok(Ok(_)) | Err(_) => {}
                Ok(Err(error)) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Ok(Err(_)) => return Err(Error::new("stdin 读取失败")),
            }
        }
    }

    fn restore(&mut self) -> Result<()> {
        fcntl(&self.file, FcntlArg::F_SETFL(self.flags))
            .map_err(|_| Error::new("stdin 标志恢复失败"))?;
        self.restored = true;
        Ok(())
    }
}

impl Drop for Stdin {
    fn drop(&mut self) {
        if !self.restored {
            let _ = fcntl(&self.file, FcntlArg::F_SETFL(self.flags));
        }
    }
}
