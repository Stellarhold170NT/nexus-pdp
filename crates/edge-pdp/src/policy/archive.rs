//! The bundle archive format of the engine: a gzip-compressed tar file.

use std::io;

/// The most bytes one stored deflate block carries.
const BLOCK: usize = u16::MAX as usize;

/// Packs `files` into one archive. The same input gives the same bytes, so
/// an unchanged policy keeps its entity tag.
pub fn pack(files: &[(&str, &[u8])]) -> io::Result<Vec<u8>> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, content) in files {
        let mut header = tar::Header::new_ustar();
        header.set_size(content.len() as u64);
        header.set_mode(0o600);
        header.set_mtime(0);
        header.set_cksum();
        builder.append_data(&mut header, name, *content)?;
    }
    Ok(gzip_stored(&builder.into_inner()?))
}

/// A gzip member that stores `raw` as it is (RFC 1951 block type 0, RFC
/// 1952): the archive travels over the loopback only, and compressing it
/// would cost more than sending it.
fn gzip_stored(raw: &[u8]) -> Vec<u8> {
    // The deflate method, no flags, no time, no system.
    let mut out = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
    let mut rest = raw;
    loop {
        let (block, next) = rest.split_at(rest.len().min(BLOCK));
        let len = u16::try_from(block.len()).unwrap_or(u16::MAX);
        out.push(u8::from(next.is_empty()));
        out.extend(len.to_le_bytes());
        out.extend((!len).to_le_bytes());
        out.extend(block);
        if next.is_empty() {
            break;
        }
        rest = next;
    }
    out.extend(crc32fast::hash(raw).to_le_bytes());
    // The format keeps the length modulo 2^32.
    #[allow(clippy::cast_possible_truncation)]
    out.extend((raw.len() as u32).to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads the member back the way the format defines it.
    fn gunzip_stored(member: &[u8]) -> Vec<u8> {
        let mut raw = Vec::new();
        let mut at = 10;
        loop {
            let len = usize::from(u16::from_le_bytes([member[at + 1], member[at + 2]]));
            let last = member[at] == 1;
            raw.extend(&member[at + 5..at + 5 + len]);
            at += 5 + len;
            if last {
                break;
            }
        }
        assert_eq!(member[at..at + 4], crc32fast::hash(&raw).to_le_bytes());
        assert_eq!(member.len(), at + 8);
        raw
    }

    #[test]
    fn an_archive_holds_its_files_across_block_borders() {
        for size in [0, 1, BLOCK, 3 * BLOCK + 7] {
            let content = vec![7; size];
            let packed = pack(&[("data.json", &content), (".manifest", b"{}")]).unwrap();
            assert_eq!(packed, pack(&[("data.json", &content), (".manifest", b"{}")]).unwrap());
            let raw = gunzip_stored(&packed);
            let mut archive = tar::Archive::new(raw.as_slice());
            let files: Vec<(String, u64)> = archive
                .entries()
                .unwrap()
                .map(|entry| {
                    let entry = entry.unwrap();
                    (entry.path().unwrap().display().to_string(), entry.size())
                })
                .collect();
            let want = [("data.json".to_string(), size as u64), (".manifest".to_string(), 2)];
            assert_eq!(files, want);
        }
    }
}
