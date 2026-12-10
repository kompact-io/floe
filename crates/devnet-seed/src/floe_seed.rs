//! Floe's own side of the seed: the `tables/tvar` UTxO table and the `<slot>.<hash>.tar.zst`
//! that `floe run --seed` takes. The reader is `ingest::{tvar, mempack}`; the tests
//! below read what this writes with it, so a format change fails here, not on a devnet.

use std::{fs::File, io::Write, path::Path};

use anyhow::{Context, Result};

/// Where the reader looks for the table inside the archive.
const TVAR_PATH: &str = "floe-seed/tables/tvar";

/// One ADA-only genesis output.
pub struct Utxo {
    pub tx_id: [u8; 32],
    pub index: u16,
    /// Raw address bytes.
    pub address: Vec<u8>,
    pub lovelace: u64,
}

/// CBOR `array(1)` holding a definite-length map of `bytes(34) -> bytes(n)`, where the key
/// is the tx id then the big-endian output index and the value is a MemPack output.
pub fn tvar(utxos: &[Utxo]) -> Vec<u8> {
    let mut out = vec![0x81];
    head(&mut out, 5, utxos.len() as u64);
    for u in utxos {
        let mut key = [0; 34];
        key[..32].copy_from_slice(&u.tx_id);
        key[32..].copy_from_slice(&u.index.to_be_bytes());
        head(&mut out, 2, key.len() as u64);
        out.extend_from_slice(&key);
        let value = mempack_coin_output(&u.address, u.lovelace);
        head(&mut out, 2, value.len() as u64);
        out.extend_from_slice(&value);
    }
    out
}

/// A zstd-compressed tar holding only the table.
pub fn write_archive(path: &Path, tvar: &[u8]) -> Result<()> {
    let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
    let mut zst = zstd::Encoder::new(file, 0)?;
    let mut tar = tar::Builder::new(&mut zst);
    let mut header = tar::Header::new_gnu();
    header.set_size(tvar.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    tar.append_data(&mut header, TVAR_PATH, tvar)?;
    tar.finish()?;
    drop(tar);
    zst.finish()?.flush()?;
    Ok(())
}

/// CBOR initial byte and argument, shortest form.
fn head(out: &mut Vec<u8>, major: u8, n: u64) {
    let m = major << 5;
    match n {
        0..=23 => out.push(m | n as u8),
        24..=0xff => out.extend([m | 24, n as u8]),
        0x100..=0xffff => {
            out.push(m | 25);
            out.extend((n as u16).to_be_bytes());
        }
        0x1_0000..=0xffff_ffff => {
            out.push(m | 26);
            out.extend((n as u32).to_be_bytes());
        }
        _ => {
            out.push(m | 27);
            out.extend(n.to_be_bytes());
        }
    }
}

/// MemPack for an output with an uncompressed address, only a coin, no datum or script.
fn mempack_coin_output(address: &[u8], lovelace: u64) -> Vec<u8> {
    fn put_varuint(out: &mut Vec<u8>, n: u64) {
        let mut shift = (63 - n.max(1).leading_zeros()) / 7 * 7;
        while shift > 0 {
            out.push(((n >> shift) as u8 & 0x7f) | 0x80);
            shift -= 7;
        }
        out.push(n as u8 & 0x7f);
    }
    let mut out = vec![0];
    put_varuint(&mut out, address.len() as u64);
    out.extend_from_slice(address);
    out.push(0);
    put_varuint(&mut out, lovelace);
    out
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::ingest::{mempack::decode_tx_out, tvar::for_each_entry};

    use super::*;

    fn sample() -> Vec<Utxo> {
        // 29 bytes: a Shelley enterprise address. Amounts straddle the varuint widths.
        [0, 1, 127, 128, 1_000_000, 1_000_000_000_000_000]
            .into_iter()
            .enumerate()
            .map(|(i, lovelace)| Utxo {
                tx_id: [7; 32],
                index: i as u16,
                address: std::iter::once(0x60).chain([i as u8; 28]).collect(),
                lovelace,
            })
            .collect()
    }

    fn check(tvar: &[u8], want: &[Utxo]) {
        let mut got = Vec::new();
        for_each_entry(tvar, |key, value| {
            let out = decode_tx_out(value)?;
            got.push((key.to_vec(), out.address, out.coin));
            Ok(true)
        })
        .unwrap();
        assert_eq!(got.len(), want.len());
        for (g, w) in got.iter().zip(want) {
            let mut key = w.tx_id.to_vec();
            key.extend(w.index.to_be_bytes());
            assert_eq!((&g.0, &g.1, g.2), (&key, &w.address, w.lovelace));
        }
    }

    #[test]
    fn tvar_is_read_back_by_floes_reader() {
        check(&tvar(&sample()), &sample());
    }

    #[test]
    fn a_long_table_gets_a_wide_map_header() {
        let many: Vec<Utxo> = (0..300)
            .map(|i| Utxo {
                tx_id: [1; 32],
                index: i,
                address: vec![0x60; 29],
                lovelace: 5_000_000,
            })
            .collect();
        check(&tvar(&many), &many);
    }

    #[test]
    fn archive_holds_the_table_where_the_reader_looks() {
        let dir = std::env::temp_dir().join(format!("floe-devnet-seed-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.tar.zst");
        let table = tvar(&sample());
        write_archive(&path, &table).unwrap();
        let mut tar = tar::Archive::new(zstd::Decoder::new(File::open(&path).unwrap()).unwrap());
        let mut found = Vec::new();
        for entry in tar.entries().unwrap() {
            let mut entry = entry.unwrap();
            assert_eq!(entry.path().unwrap().to_str(), Some(TVAR_PATH));
            entry.read_to_end(&mut found).unwrap();
        }
        assert_eq!(found, table);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
