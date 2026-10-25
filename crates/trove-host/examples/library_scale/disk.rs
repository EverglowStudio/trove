//! Driver-owned evidence only: 36-byte UUID maps and separate 8-byte command maps.
use super::{Result, check};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};

pub fn fresh(path: &Path) -> Result<File> {
    Ok(OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)?)
}
pub fn write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut file = fresh(path)?;
    serde_json::to_writer_pretty(&mut file, value)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}
pub fn read_bounded(path: &Path, maximum: u64) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    File::open(path)?.take(maximum + 1).read_to_end(&mut data)?;
    check(
        data.len() as u64 <= maximum,
        "evidence/input file exceeds read bound",
    )?;
    Ok(data)
}
pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_slice(&read_bounded(
        path,
        8 * 1024 * 1024,
    )?)?)
}
pub fn sha256(path: &Path) -> Result<String> {
    let mut file = File::open(path)?;
    let mut block = [0u8; 256 * 1024];
    let mut hash = Sha256::new();
    loop {
        let n = file.read(&mut block)?;
        if n == 0 {
            break;
        }
        hash.update(&block[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}
pub fn uuid(id: &str) -> Result<()> {
    check(
        uuid::Uuid::parse_str(id)?.hyphenated().to_string() == id,
        "noncanonical UUID",
    )
}

pub struct IdMap {
    ids: File,
    commands: File,
    slots: u64,
}
impl IdMap {
    pub fn paths(root: &Path, name: &str) -> [PathBuf; 2] {
        [
            root.join(format!("{name}.uuid-map")),
            root.join(format!("{name}.command-map")),
        ]
    }
    pub fn create(root: &Path, name: &str, slots: u64) -> Result<Self> {
        let [ids, commands] = Self::paths(root, name);
        let ids = fresh(&ids)?;
        let commands = fresh(&commands)?;
        ids.set_len(slots * 36)?;
        commands.set_len(slots * 8)?;
        Ok(Self {
            ids,
            commands,
            slots,
        })
    }
    pub fn open(root: &Path, name: &str, slots: u64) -> Result<Self> {
        let [ids, commands] = Self::paths(root, name);
        let ids = File::open(ids)?;
        let commands = File::open(commands)?;
        check(
            ids.metadata()?.len() == slots * 36 && commands.metadata()?.len() == slots * 8,
            "mapping length",
        )?;
        Ok(Self {
            ids,
            commands,
            slots,
        })
    }
    pub fn put(&mut self, index: u64, id: &str, command: u64) -> Result<()> {
        check(index < self.slots && command != 0, "mapping index/command")?;
        uuid(id)?;
        self.ids.seek(SeekFrom::Start(index * 36))?;
        let mut previous = [0u8; 36];
        self.ids.read_exact(&mut previous)?;
        check(previous == [0; 36], "UUID mapping overwrite")?;
        self.ids.seek(SeekFrom::Start(index * 36))?;
        self.ids.write_all(id.as_bytes())?;
        self.commands.seek(SeekFrom::Start(index * 8))?;
        self.commands.write_all(&command.to_le_bytes())?;
        Ok(())
    }
    pub fn get(&mut self, index: u64) -> Result<(String, u64)> {
        check(index < self.slots, "mapping index")?;
        let mut id = [0u8; 36];
        self.ids.seek(SeekFrom::Start(index * 36))?;
        self.ids.read_exact(&mut id)?;
        let id = String::from_utf8(id.to_vec())?;
        uuid(&id)?;
        let mut command = [0u8; 8];
        self.commands.seek(SeekFrom::Start(index * 8))?;
        self.commands.read_exact(&mut command)?;
        let command = u64::from_le_bytes(command);
        check(command != 0, "unassigned command mapping")?;
        Ok((id, command))
    }
    pub fn sync(&self) -> Result<()> {
        self.ids.sync_all()?;
        self.commands.sync_all()?;
        Ok(())
    }
}

/// Used only to find roots from actual included edges; never infer the rooted topology.
pub struct Incoming {
    file: File,
    slots: u64,
}
impl Incoming {
    pub fn create(path: &Path, slots: u64) -> Result<Self> {
        let file = fresh(path)?;
        file.set_len(slots * 8)?;
        Ok(Self { file, slots })
    }
    pub fn count(&mut self, index: u64) -> Result<u64> {
        check(index < self.slots, "incoming index")?;
        self.file.seek(SeekFrom::Start(index * 8))?;
        let mut bytes = [0u8; 8];
        self.file.read_exact(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
    pub fn add(&mut self, index: u64) -> Result<()> {
        let n = self
            .count(index)?
            .checked_add(1)
            .ok_or("incoming overflow")?;
        self.file.seek(SeekFrom::Start(index * 8))?;
        self.file.write_all(&n.to_le_bytes())?;
        Ok(())
    }
    pub fn sync(&self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }
}

/// An order-independent SHA-256 sum plus count detects lost, duplicated or changed
/// records across different traversal orders. It is an audit checksum, not a signature.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Bag {
    pub count: u64,
    pub sum: [u64; 4],
}
impl Bag {
    fn words(value: &impl Serialize) -> Result<[u64; 4]> {
        let hash = Sha256::digest(serde_json::to_vec(value)?);
        let mut words = [0; 4];
        for (word, bytes) in words.iter_mut().zip(hash.as_chunks::<8>().0) {
            *word = u64::from_le_bytes(*bytes);
        }
        Ok(words)
    }
    pub fn add(&mut self, value: &impl Serialize) -> Result<()> {
        self.count += 1;
        for (sum, word) in self.sum.iter_mut().zip(Self::words(value)?) {
            *sum = sum.wrapping_add(word);
        }
        Ok(())
    }
    pub fn replace(&mut self, before: &impl Serialize, after: &impl Serialize) -> Result<()> {
        for (sum, word) in self.sum.iter_mut().zip(Self::words(before)?) {
            *sum = sum.wrapping_sub(word);
        }
        for (sum, word) in self.sum.iter_mut().zip(Self::words(after)?) {
            *sum = sum.wrapping_add(word);
        }
        Ok(())
    }
}
