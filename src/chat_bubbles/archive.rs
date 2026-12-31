use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
};

use flate2::{read::DeflateDecoder, Crc};

use super::validation::{Invalid, Result, MAX_PACK_BYTES};

const ENTRY_LIMIT: usize = 300;
const ENTRY_BYTES: usize = 512 * 1024;
// Same unpacked-size and compression-ratio bounds as the shared theme reader.
const TOTAL_BYTES: usize = 40 * 1024 * 1024;
const RATIO: usize = 200;
const EOCD: u32 = 0x0605_4b50;
const CENTRAL: u32 = 0x0201_4b50;
const LOCAL: u32 = 0x0403_4b50;

fn bad_zip() -> Invalid {
    Invalid("bad_zip")
}

fn account_expansion(total: &mut usize, packed: usize, expanded: usize) -> Result<()> {
    if expanded > ENTRY_BYTES || expanded > packed.saturating_mul(RATIO) {
        return Err(Invalid("too_big"));
    }
    *total = total
        .checked_add(expanded)
        .filter(|sum| *sum <= TOTAL_BYTES)
        .ok_or(Invalid("too_big"))?;
    Ok(())
}

fn u16_at(bytes: &[u8], offset: usize) -> Result<usize> {
    Ok(u16::from_le_bytes(
        bytes
            .get(offset..offset + 2)
            .ok_or_else(bad_zip)?
            .try_into()
            .map_err(|_| bad_zip())?,
    )
    .into())
}

fn u32_at(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(
        bytes
            .get(offset..offset + 4)
            .ok_or_else(bad_zip)?
            .try_into()
            .map_err(|_| bad_zip())?,
    ))
}

pub(super) fn safe_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 240
        && !path
            .chars()
            .any(|c| c.is_control() || matches!(c, '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|'))
        && path
            .split('/')
            .all(|component| !matches!(component, "" | "." | ".."))
}

// ZIP64 extras are forbidden even when 32-bit fields happen to fit.
fn check_extra(mut fields: &[u8]) -> Result<()> {
    while !fields.is_empty() {
        let kind = u16_at(fields, 0)?;
        let size = u16_at(fields, 2)?;
        if kind == 1 {
            return Err(bad_zip());
        }
        fields = fields.get(4 + size..).ok_or_else(bad_zip)?;
    }
    Ok(())
}

pub(super) fn read(bytes: &[u8]) -> Result<BTreeMap<String, Vec<u8>>> {
    if bytes.len() > MAX_PACK_BYTES {
        return Err(Invalid("too_big"));
    }
    let last = bytes.len().checked_sub(22).ok_or_else(bad_zip)?;
    let end = (last.saturating_sub(0xffff)..=last)
        .rev()
        .find(|&at| u32_at(bytes, at) == Ok(EOCD) && u16_at(bytes, at + 20) == Ok(last - at))
        .ok_or_else(bad_zip)?;
    let count = u16_at(bytes, end + 10)?;
    let dir_len = u32_at(bytes, end + 12)? as usize;
    let dir = u32_at(bytes, end + 16)? as usize;
    if u32_at(bytes, end + 4)? != 0
        || u16_at(bytes, end + 8)? != count
        || dir.checked_add(dir_len) != Some(end)
        || count == u16::MAX as usize
    {
        return Err(bad_zip());
    }
    if count > ENTRY_LIMIT {
        return Err(Invalid("too_many_files"));
    }
    let mut entries = BTreeMap::new();
    let mut names = BTreeSet::new();
    let mut ranges = BTreeMap::new();
    let mut cursor = dir;
    let mut total = 0;
    for _ in 0..count {
        let central = bytes.get(cursor..end).ok_or_else(bad_zip)?;
        if u32_at(central, 0)? != CENTRAL || u16_at(central, 34)? != 0 {
            return Err(bad_zip());
        }
        let flags = u16_at(central, 8)?;
        let method = u16_at(central, 10)?;
        let crc = u32_at(central, 16)?;
        let packed = u32_at(central, 20)? as usize;
        let expanded = u32_at(central, 24)? as usize;
        let name_end = 46 + u16_at(central, 28)?;
        let extra_end = name_end + u16_at(central, 30)?;
        cursor += extra_end + u16_at(central, 32)?;
        check_extra(central.get(name_end..extra_end).ok_or_else(bad_zip)?)?;
        let unix_mode = (u32_at(central, 38)? >> 16) & 0o170000;
        let offset = u32_at(central, 42)? as usize;
        let name_bytes = central.get(46..name_end).ok_or_else(bad_zip)?;
        let name = std::str::from_utf8(name_bytes).map_err(|_| Invalid("bad_path"))?;
        let directory = name.ends_with('/');
        let path = name.strip_suffix('/').unwrap_or(name);
        if !safe_path(path)
            || !matches!(unix_mode, 0 | 0o040000 | 0o100000)
            || !names.insert(path.to_lowercase())
        {
            return Err(Invalid("bad_path"));
        }
        // Allow deflate options, a trailing data descriptor and UTF-8.
        if flags & !0x080e != 0 || !matches!(method, 0 | 8) {
            return Err(bad_zip());
        }
        account_expansion(&mut total, packed, expanded)?;
        let local = bytes.get(offset..dir).ok_or_else(bad_zip)?;
        if u32_at(local, 0)? != LOCAL || u16_at(local, 6)? != flags || u16_at(local, 8)? != method {
            return Err(bad_zip());
        }
        let local_name_end = 30 + u16_at(local, 26)?;
        if local.get(30..local_name_end) != Some(name_bytes) {
            return Err(bad_zip());
        }
        let data_at = local_name_end + u16_at(local, 28)?;
        check_extra(local.get(local_name_end..data_at).ok_or_else(bad_zip)?)?;
        let local_crc = u32_at(local, 14)?;
        let local_packed = u32_at(local, 18)? as usize;
        let local_size = u32_at(local, 22)? as usize;
        if flags & 8 == 0 && (local_crc, local_packed, local_size) != (crc, packed, expanded) {
            return Err(bad_zip());
        }
        let data_end = data_at.checked_add(packed).ok_or_else(bad_zip)?;
        let data = local.get(data_at..data_end).ok_or_else(bad_zip)?;
        let range_end = if flags & 8 != 0 {
            let descriptor = if u32_at(local, data_end)? == 0x0807_4b50 {
                data_end + 4
            } else {
                data_end
            };
            if u32_at(local, descriptor)? != crc
                || u32_at(local, descriptor + 4)? as usize != packed
                || u32_at(local, descriptor + 8)? as usize != expanded
            {
                return Err(bad_zip());
            }
            descriptor + 12
        } else {
            data_end
        };
        if ranges.insert(offset, offset + range_end).is_some() {
            return Err(bad_zip());
        }
        let decoded = match method {
            0 if packed == expanded => data.to_vec(),
            8 => {
                let mut out = Vec::with_capacity(expanded);
                let mut inflater = DeflateDecoder::new(data);
                (&mut inflater)
                    .take((expanded + 1) as u64)
                    .read_to_end(&mut out)
                    .map_err(|_| bad_zip())?;
                if out.len() != expanded || inflater.total_in() != packed as u64 {
                    return Err(bad_zip());
                }
                out
            }
            _ => return Err(bad_zip()),
        };
        let mut checksum = Crc::new();
        checksum.update(&decoded);
        if checksum.sum() != crc || (directory && !decoded.is_empty()) {
            return Err(bad_zip());
        }
        if !directory {
            entries.insert(name.to_owned(), decoded);
        }
    }
    let mut last_end = 0;
    for (start, end) in ranges {
        if start < last_end {
            return Err(bad_zip());
        }
        last_end = end;
    }
    if cursor != end {
        return Err(bad_zip());
    }
    if let Some(top) = entries
        .keys()
        .next()
        .and_then(|name| name.split_once('/'))
        .map(|(top, _)| format!("{top}/"))
        .filter(|top| {
            !entries.contains_key("bubble.json")
                && entries.contains_key(&format!("{top}bubble.json"))
                && entries.keys().all(|name| name.starts_with(top))
        })
    {
        return Ok(entries
            .into_iter()
            .map(|(path, bytes)| (path[top.len()..].into(), bytes))
            .collect());
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_expansion_is_bounded_even_for_individually_valid_entries() {
        let mut total = 0;
        for _ in 0..(TOTAL_BYTES / ENTRY_BYTES) {
            account_expansion(&mut total, ENTRY_BYTES, ENTRY_BYTES).unwrap();
        }
        assert_eq!(total, TOTAL_BYTES);
        assert_eq!(account_expansion(&mut total, 1, 1), Err(Invalid("too_big")));
    }
}
