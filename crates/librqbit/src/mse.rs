//! Message Stream Encryption (MSE, also "Protocol Encryption"): the obfuscation
//! µTorrent, qBittorrent/libtorrent and Transmission speak. A 768-bit
//! Diffie-Hellman exchange, then RC4 in both directions (or, if both sides agree,
//! plaintext after the exchange).
//!
//! Spec: <https://wiki.vuze.com/w/Message_Stream_Encryption>
//!
//! ```text
//! A->B: Ya, PadA
//! B->A: Yb, PadB
//! A->B: HASH('req1', S), HASH('req2', SKEY) xor HASH('req3', S),
//!       ENCRYPT(VC, crypto_provide, len(PadC), PadC, len(IA)), ENCRYPT(IA)
//! B->A: ENCRYPT(VC, crypto_select, len(PadD), PadD), ENCRYPT2(payload)
//! ```
//!
//! SKEY is the info hash, so B finds the torrent from `HASH('req2', SKEY)`.
//! Many peers (qBittorrent by default) dial encrypted first, and some accept
//! nothing else, so without this they are lost both ways.

use std::{
    io::IoSliceMut,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use anyhow::{Context as _, bail};
use librqbit_core::hash_id::Id20;
use num_bigint::BigUint;
use sha1w::{ISha1, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::{
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
    vectored_traits::AsyncReadVectored,
};

const P_HEX: &[u8] = b"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";
const KEY_LEN: usize = 96;
const MAX_PAD: usize = 512;
const VC: [u8; 8] = [0; 8];
pub(crate) const CRYPTO_PLAIN: u32 = 0x01;
pub(crate) const CRYPTO_RC4: u32 = 0x02;
/// Our own padding: the spec allows up to 512 random bytes; a little is enough.
const OUR_PAD_MAX: usize = 64;

/// The first 20 bytes of a plaintext BitTorrent handshake.
pub(crate) const PLAIN_PREFIX: &[u8; 20] = b"\x13BitTorrent protocol";

fn prime() -> BigUint {
    BigUint::parse_bytes(P_HEX, 16).expect("valid prime")
}

fn sha1(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finish()
}

fn xor20(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut r = [0u8; 20];
    for i in 0..20 {
        r[i] = a[i] ^ b[i];
    }
    r
}

/// HASH('req2', SKEY): what an incoming connection is matched on.
pub(crate) fn req2_hash(info_hash: &Id20) -> [u8; 20] {
    sha1(&[b"req2", &info_hash.0])
}

#[derive(Clone)]
pub(crate) struct Rc4 {
    s: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4 {
    /// RC4 with the first 1024 bytes of keystream thrown away, as MSE wants.
    fn new(key: &[u8]) -> Self {
        let mut s = [0u8; 256];
        for (i, x) in (0u8..=255).zip(s.iter_mut()) {
            *x = i;
        }
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut rc4 = Self { s, i: 0, j: 0 };
        rc4.apply(&mut [0u8; 1024]);
        rc4
    }

    fn apply(&mut self, buf: &mut [u8]) {
        let (mut i, mut j, s) = (self.i, self.j, &mut self.s);
        for b in buf.iter_mut() {
            i = i.wrapping_add(1);
            j = j.wrapping_add(s[i as usize]);
            s.swap(i as usize, j as usize);
            *b ^= s[(s[i as usize].wrapping_add(s[j as usize])) as usize];
        }
        self.i = i;
        self.j = j;
    }
}

struct Dh {
    x: BigUint,
    p: BigUint,
    public: [u8; KEY_LEN],
}

impl Dh {
    fn new() -> Self {
        let p = prime();
        let x = BigUint::from_bytes_be(&rand::random::<[u8; 20]>());
        let y = BigUint::from(2u32).modpow(&x, &p);
        Self {
            public: to_key(&y),
            x,
            p,
        }
    }

    fn secret(&self, other: &[u8]) -> anyhow::Result<[u8; KEY_LEN]> {
        let y = BigUint::from_bytes_be(other);
        if y <= BigUint::from(1u32) || y >= &self.p - 1u32 {
            bail!("bad DH public key");
        }
        Ok(to_key(&y.modpow(&self.x, &self.p)))
    }
}

fn to_key(n: &BigUint) -> [u8; KEY_LEN] {
    let b = n.to_bytes_be();
    let mut out = [0u8; KEY_LEN];
    out[KEY_LEN - b.len()..].copy_from_slice(&b);
    out
}

fn our_pad() -> Vec<u8> {
    let len = rand::random::<u8>() as usize % (OUR_PAD_MAX + 1);
    (0..len).map(|_| rand::random::<u8>()).collect()
}

/// Reads more bytes into `buf` (at least one), failing on EOF.
async fn read_more(r: &mut BoxAsyncReadVectored, buf: &mut Vec<u8>) -> anyhow::Result<()> {
    let mut tmp = [0u8; 2048];
    let n = r.read(&mut tmp).await.context("error reading")?;
    if n == 0 {
        bail!("peer disconnected during encryption handshake");
    }
    buf.extend_from_slice(&tmp[..n]);
    Ok(())
}

async fn fill(r: &mut BoxAsyncReadVectored, buf: &mut Vec<u8>, len: usize) -> anyhow::Result<()> {
    while buf.len() < len {
        read_more(r, buf).await?;
    }
    Ok(())
}

/// Reads until `pattern` shows up within the first `limit` bytes of `buf`,
/// and returns where it starts.
async fn sync_on(
    r: &mut BoxAsyncReadVectored,
    buf: &mut Vec<u8>,
    pattern: &[u8],
    limit: usize,
) -> anyhow::Result<usize> {
    loop {
        if let Some(pos) = buf.windows(pattern.len()).position(|w| w == pattern) {
            return Ok(pos);
        }
        if buf.len() >= limit {
            bail!("no sync pattern in the encryption handshake");
        }
        read_more(r, buf).await?;
    }
}

/// The connection after the handshake: what was read past it first, then the
/// rest of the stream, decrypted if RC4 was chosen.
pub(crate) struct MseReader {
    inner: BoxAsyncReadVectored,
    prefix: Vec<u8>,
    pos: usize,
    cipher: Option<Rc4>,
}

impl MseReader {
    /// A reader that first gives back `prefix` (already plain), then the stream as is.
    pub(crate) fn plain_with_prefix(inner: BoxAsyncReadVectored, prefix: Vec<u8>) -> Self {
        Self {
            inner,
            prefix,
            pos: 0,
            cipher: None,
        }
    }
}

impl AsyncRead for MseReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.pos < this.prefix.len() {
            let n = (this.prefix.len() - this.pos).min(buf.remaining());
            buf.put_slice(&this.prefix[this.pos..this.pos + n]);
            this.pos += n;
            if this.pos == this.prefix.len() {
                this.prefix = Vec::new();
                this.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        let before = buf.filled().len();
        std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        if let Some(c) = this.cipher.as_mut() {
            c.apply(&mut buf.filled_mut()[before..]);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncReadVectored for MseReader {
    fn poll_read_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if this.pos < this.prefix.len() {
            let mut total = 0;
            for s in vec.iter_mut() {
                let n = (this.prefix.len() - this.pos).min(s.len());
                s[..n].copy_from_slice(&this.prefix[this.pos..this.pos + n]);
                this.pos += n;
                total += n;
                if this.pos == this.prefix.len() {
                    break;
                }
            }
            if this.pos == this.prefix.len() {
                this.prefix = Vec::new();
                this.pos = 0;
            }
            return Poll::Ready(Ok(total));
        }
        let n = std::task::ready!(Pin::new(&mut this.inner).poll_read_vectored(cx, vec))?;
        if let Some(c) = this.cipher.as_mut() {
            let mut left = n;
            for s in vec.iter_mut() {
                if left == 0 {
                    break;
                }
                let k = left.min(s.len());
                c.apply(&mut s[..k]);
                left -= k;
            }
        }
        Poll::Ready(Ok(n))
    }
}

/// Encrypts what goes out. Bytes are reported written only once the inner
/// writer took them, so `write_all` never leaves anything buffered here.
/// Relies on the caller retrying with the same bytes after `Pending` or a short
/// write, as `write_all` does (the only way rqbit writes to peers).
pub(crate) struct MseWriter {
    inner: BoxAsyncWrite,
    cipher: Rc4,
    /// Encrypted bytes not taken by `inner` yet: the next `enc.len() - pos`
    /// bytes the caller offers.
    enc: Vec<u8>,
    pos: usize,
}

impl AsyncWrite for MseWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if this.pos == this.enc.len() {
            if buf.is_empty() {
                return Poll::Ready(Ok(0));
            }
            let n = buf.len().min(64 * 1024);
            this.enc.clear();
            this.enc.extend_from_slice(&buf[..n]);
            this.cipher.apply(&mut this.enc);
            this.pos = 0;
        }
        let k = std::task::ready!(Pin::new(&mut this.inner).poll_write(cx, &this.enc[this.pos..]))?;
        this.pos += k;
        Poll::Ready(Ok(k))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

pub(crate) struct Established {
    pub reader: BoxAsyncReadVectored,
    pub writer: BoxAsyncWrite,
    pub rc4: bool,
}

fn finish(
    reader: BoxAsyncReadVectored,
    writer: BoxAsyncWrite,
    prefix: Vec<u8>,
    rc4: Option<(Rc4, Rc4)>,
) -> Established {
    match rc4 {
        Some((dec, enc)) => Established {
            reader: Box::new(MseReader {
                inner: reader,
                prefix,
                pos: 0,
                cipher: Some(dec),
            }),
            writer: Box::new(MseWriter {
                inner: writer,
                cipher: enc,
                enc: Vec::new(),
                pos: 0,
            }),
            rc4: true,
        },
        None => Established {
            reader: if prefix.is_empty() {
                reader
            } else {
                Box::new(MseReader::plain_with_prefix(reader, prefix))
            },
            writer,
            rc4: false,
        },
    }
}

/// Our side of an outgoing connection (A). `crypto_provide` is what we offer;
/// the peer picks.
pub(crate) async fn initiate(
    mut reader: BoxAsyncReadVectored,
    mut writer: BoxAsyncWrite,
    info_hash: Id20,
    crypto_provide: u32,
    timeout: Duration,
) -> anyhow::Result<Established> {
    tokio::time::timeout(timeout, async move {
        let dh = Dh::new();
        let mut out = dh.public.to_vec();
        out.extend_from_slice(&our_pad());
        writer.write_all(&out).await.context("error writing Ya")?;

        let mut buf = Vec::with_capacity(1024);
        fill(&mut reader, &mut buf, KEY_LEN).await?;
        let s = dh.secret(&buf[..KEY_LEN])?;
        buf.drain(..KEY_LEN);
        let skey = &info_hash.0;

        let mut enc = Rc4::new(&sha1(&[b"keyA", &s, skey]));
        let dec = Rc4::new(&sha1(&[b"keyB", &s, skey]));

        let mut msg = Vec::with_capacity(60);
        msg.extend_from_slice(&sha1(&[b"req1", &s]));
        msg.extend_from_slice(&xor20(&req2_hash(&info_hash), &sha1(&[b"req3", &s])));
        let mut tail = Vec::with_capacity(16);
        tail.extend_from_slice(&VC);
        tail.extend_from_slice(&crypto_provide.to_be_bytes());
        tail.extend_from_slice(&0u16.to_be_bytes()); // len(PadC)
        tail.extend_from_slice(&0u16.to_be_bytes()); // len(IA): the handshake goes after
        enc.apply(&mut tail);
        msg.extend_from_slice(&tail);
        writer.write_all(&msg).await.context("error writing req1")?;

        // B's VC, encrypted, ends PadB (up to 512 bytes)
        let mut vc = VC;
        dec.clone().apply(&mut vc);
        let mut dec = dec;
        let at = sync_on(&mut reader, &mut buf, &vc, MAX_PAD + VC.len()).await?;
        buf.drain(..at);
        fill(&mut reader, &mut buf, 8 + 4 + 2).await?;
        let mut head = [0u8; 14];
        head.copy_from_slice(&buf[..14]);
        dec.apply(&mut head);
        buf.drain(..14);
        let select = u32::from_be_bytes(head[8..12].try_into().unwrap());
        let pad_d = u16::from_be_bytes(head[12..14].try_into().unwrap()) as usize;
        if pad_d > MAX_PAD {
            bail!("PadD too long");
        }
        fill(&mut reader, &mut buf, pad_d).await?;
        dec.apply(&mut buf[..pad_d]);
        buf.drain(..pad_d);

        let rc4 = if select == CRYPTO_RC4 && crypto_provide & CRYPTO_RC4 != 0 {
            dec.apply(&mut buf);
            Some((dec, enc))
        } else if select == CRYPTO_PLAIN && crypto_provide & CRYPTO_PLAIN != 0 {
            None
        } else {
            bail!("peer selected unsupported crypto {select:#x}");
        };
        Ok(finish(reader, writer, buf, rc4))
    })
    .await
    .context("timeout in encryption handshake")?
}

/// The other side (B), for an incoming connection whose first bytes, `first`,
/// are not a plaintext handshake. `find` maps HASH('req2', info_hash) to a
/// torrent we have.
pub(crate) async fn accept(
    mut reader: BoxAsyncReadVectored,
    mut writer: BoxAsyncWrite,
    first: Vec<u8>,
    find: impl Fn(&[u8; 20]) -> Option<Id20>,
    allow_plain: bool,
    timeout: Duration,
) -> anyhow::Result<(Established, Id20)> {
    tokio::time::timeout(timeout, async move {
        let mut buf = first;
        fill(&mut reader, &mut buf, KEY_LEN).await?;
        let dh = Dh::new();
        let s = dh.secret(&buf[..KEY_LEN])?;
        buf.drain(..KEY_LEN);
        let mut out = dh.public.to_vec();
        out.extend_from_slice(&our_pad());
        writer.write_all(&out).await.context("error writing Yb")?;

        let req1 = sha1(&[b"req1", &s]);
        let at = sync_on(&mut reader, &mut buf, &req1, MAX_PAD + 20).await?;
        buf.drain(..at + 20);
        fill(&mut reader, &mut buf, 20).await?;
        let mut x = [0u8; 20];
        x.copy_from_slice(&buf[..20]);
        buf.drain(..20);
        let info_hash = find(&xor20(&x, &sha1(&[b"req3", &s])))
            .context("encrypted connection for a torrent we don't have")?;
        let skey = &info_hash.0;
        let mut dec = Rc4::new(&sha1(&[b"keyA", &s, skey]));
        let mut enc = Rc4::new(&sha1(&[b"keyB", &s, skey]));

        fill(&mut reader, &mut buf, 14).await?;
        let mut head = [0u8; 14];
        head.copy_from_slice(&buf[..14]);
        dec.apply(&mut head);
        buf.drain(..14);
        if head[..8] != VC {
            bail!("bad VC");
        }
        let provide = u32::from_be_bytes(head[8..12].try_into().unwrap());
        let pad_c = u16::from_be_bytes(head[12..14].try_into().unwrap()) as usize;
        if pad_c > MAX_PAD {
            bail!("PadC too long");
        }
        fill(&mut reader, &mut buf, pad_c + 2).await?;
        dec.apply(&mut buf[..pad_c + 2]);
        let ia_len = u16::from_be_bytes([buf[pad_c], buf[pad_c + 1]]) as usize;
        buf.drain(..pad_c + 2);
        fill(&mut reader, &mut buf, ia_len).await?;
        dec.apply(&mut buf[..ia_len]); // IA is under keyA either way

        let select = if provide & CRYPTO_RC4 != 0 {
            CRYPTO_RC4
        } else if provide & CRYPTO_PLAIN != 0 && allow_plain {
            CRYPTO_PLAIN
        } else {
            bail!("peer offers no crypto we take ({provide:#x})");
        };
        let mut reply = Vec::with_capacity(14);
        reply.extend_from_slice(&VC);
        reply.extend_from_slice(&select.to_be_bytes());
        reply.extend_from_slice(&0u16.to_be_bytes());
        enc.apply(&mut reply);
        writer.write_all(&reply).await.context("error writing VC")?;

        let rc4 = if select == CRYPTO_RC4 {
            dec.apply(&mut buf[ia_len..]);
            Some((dec, enc))
        } else {
            None
        };
        Ok((finish(reader, writer, buf, rc4), info_hash))
    })
    .await
    .context("timeout in encryption handshake")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vectored_traits::AsyncReadVectoredIntoCompat;

    fn pair() -> (
        (BoxAsyncReadVectored, BoxAsyncWrite),
        (BoxAsyncReadVectored, BoxAsyncWrite),
    ) {
        let (a, b) = tokio::io::duplex(4096);
        let (ar, aw) = tokio::io::split(a);
        let (br, bw) = tokio::io::split(b);
        (
            (Box::new(ar.into_vectored_compat()), Box::new(aw)),
            (Box::new(br.into_vectored_compat()), Box::new(bw)),
        )
    }

    async fn roundtrip(provide: u32, allow_plain: bool, expect_rc4: bool) {
        let ih = Id20::new([7; 20]);
        let ((ar, aw), (mut br, bw)) = pair();
        let a = tokio::spawn(async move {
            let mut e = initiate(ar, aw, ih, provide, Duration::from_secs(5))
                .await
                .unwrap();
            assert_eq!(e.rc4, expect_rc4);
            e.writer.write_all(b"hello from A").await.unwrap();
            let mut got = [0u8; 12];
            e.reader.read_exact(&mut got).await.unwrap();
            assert_eq!(&got, b"hello from B");
        });
        let mut first = vec![0u8; 10];
        br.read_exact(&mut first).await.unwrap();
        let want = req2_hash(&ih);
        let (mut e, found) = accept(
            br,
            bw,
            first,
            |h| (h == &want).then_some(ih),
            allow_plain,
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(found, ih);
        assert_eq!(e.rc4, expect_rc4);
        let mut got = [0u8; 12];
        e.reader.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"hello from A");
        e.writer.write_all(b"hello from B").await.unwrap();
        a.await.unwrap();
    }

    #[tokio::test]
    async fn rc4_roundtrip() {
        roundtrip(CRYPTO_PLAIN | CRYPTO_RC4, true, true).await;
    }

    #[tokio::test]
    async fn plain_after_exchange() {
        roundtrip(CRYPTO_PLAIN, true, false).await;
    }

    #[test]
    fn rc4_known_vector() {
        // RC4("Key", "Plaintext") without the drop = BBF316E8D940AF0AD3
        let mut s = [0u8; 256];
        for (i, x) in (0u8..=255).zip(s.iter_mut()) {
            *x = i;
        }
        let key = b"Key";
        let mut j: u8 = 0;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut rc4 = Rc4 { s, i: 0, j: 0 };
        let mut data = *b"Plaintext";
        rc4.apply(&mut data);
        assert_eq!(data, [0xBB, 0xF3, 0x16, 0xE8, 0xD9, 0x40, 0xAF, 0x0A, 0xD3]);
    }
}
