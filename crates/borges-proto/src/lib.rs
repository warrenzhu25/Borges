//! Sans-I/O Kafka Wire Protocol helpers and zero-copy `RecordBatch` v2 patching.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion};
use thiserror::Error;

/// Minimum byte length of a Kafka `RecordBatch` v2 header (baseOffset..recordsCount).
pub const RECORD_BATCH_V2_HEADER_LEN: usize = 61;

/// Maximum allowed decompressed payload size for a single Kafka `RecordBatch` v2
/// (64 MiB) to guard against compression bombs.
pub const MAX_DECOMPRESSED_BATCH_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum ProtoError {
    #[error("invalid RecordBatch: {0}")]
    InvalidRecordBatch(String),
    #[error("unsupported compression codec: {0}")]
    UnsupportedCompression(i16),
    #[error("unsupported API key: {0}")]
    UnsupportedApiKey(i16),
    #[error("protocol decode error: {0}")]
    Decode(String),
    #[error("protocol encode error: {0}")]
    Encode(String),
}

/// Header metadata extracted from the first Kafka `RecordBatch` v2 in a Produce payload
/// (used for idempotent producer sequence deduplication and codec validation).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordBatchMeta {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub compression: i16,
}

#[derive(Debug, Clone, Copy)]
struct BatchHeader {
    base_offset: i64,
    total_len: usize,
    stored_crc: u32,
    attributes: i16,
    last_offset_delta: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    records_count: i32,
}

#[inline]
fn be_i16(b: &[u8], off: usize) -> i16 {
    i16::from_be_bytes([b[off], b[off + 1]])
}

#[inline]
fn be_i32(b: &[u8], off: usize) -> i32 {
    i32::from_be_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline]
fn be_u32(b: &[u8], off: usize) -> u32 {
    u32::from_be_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

#[inline]
fn be_i64(b: &[u8], off: usize) -> i64 {
    i64::from_be_bytes([
        b[off],
        b[off + 1],
        b[off + 2],
        b[off + 3],
        b[off + 4],
        b[off + 5],
        b[off + 6],
        b[off + 7],
    ])
}

/// Parses and validates the 61-byte Kafka `RecordBatch` v2 header at the start of `raw`.
/// Rejects negative/overflowing `batchLength` before any slice indexing.
fn parse_batch_header(raw: &[u8]) -> Result<BatchHeader, ProtoError> {
    if raw.len() < RECORD_BATCH_V2_HEADER_LEN {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "truncated header: {} bytes",
            raw.len()
        )));
    }
    let batch_len = be_i32(raw, 8);
    let min_batch_len = (RECORD_BATCH_V2_HEADER_LEN - 12) as i32;
    if batch_len < min_batch_len || (batch_len as usize) > raw.len() - 12 {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "invalid batch_len {batch_len} (remaining {} bytes)",
            raw.len()
        )));
    }
    let total_len = 12 + batch_len as usize;
    let magic = raw[16];
    if magic != 2 {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "expected RecordBatch magic=2, got {magic}"
        )));
    }
    Ok(BatchHeader {
        base_offset: be_i64(raw, 0),
        total_len,
        stored_crc: be_u32(raw, 17),
        attributes: be_i16(raw, 21),
        last_offset_delta: be_i32(raw, 23),
        base_timestamp: be_i64(raw, 27),
        max_timestamp: be_i64(raw, 35),
        producer_id: be_i64(raw, 43),
        producer_epoch: be_i16(raw, 51),
        base_sequence: be_i32(raw, 53),
        records_count: be_i32(raw, 57),
    })
}

/// Backfills `batchLength` (bytes 8..12) and CRC32C (bytes 17..21) in a single-buffer batch.
fn finalize_batch_frame(out: &mut BytesMut) -> Result<(), ProtoError> {
    let batch_len = i32::try_from(out.len().saturating_sub(12))
        .map_err(|_| ProtoError::Encode("record batch exceeds i32::MAX bytes".into()))?;
    out[8..12].copy_from_slice(&batch_len.to_be_bytes());
    let crc = crc32c::crc32c(&out[21..]);
    out[17..21].copy_from_slice(&crc.to_be_bytes());
    Ok(())
}

/// Inspects the first Kafka `RecordBatch` v2 header without copying or decompressing.
pub fn inspect_record_batch_meta(raw: &[u8]) -> Result<RecordBatchMeta, ProtoError> {
    let hdr = parse_batch_header(raw)?;
    Ok(RecordBatchMeta {
        producer_id: hdr.producer_id,
        producer_epoch: hdr.producer_epoch,
        base_sequence: hdr.base_sequence,
        compression: hdr.attributes & 0x07,
    })
}

/// Inspects a raw Kafka `RecordBatch` v2 buffer (which may contain one or more
/// concatenated batches) and patches `baseOffset` in-place starting from
/// `first_offset`, returning `(patched_bytes, offset_span)`.
///
/// Validates all batches on `&[u8]` before taking mutable ownership so malformed
/// shared buffers never allocate. Because `baseOffset` (bytes 0..8) is outside
/// the CRC32C range (bytes 21..), no decompression or CRC recomputation is needed.
pub fn patch_record_batch_offsets(
    raw: Bytes,
    first_offset: i64,
) -> Result<(Bytes, i64), ProtoError> {
    if raw.is_empty() {
        return Ok((raw, 0));
    }

    // Pass 1: validate every concatenated batch before mutating or copying `raw`.
    let mut pos = 0usize;
    let mut next_offset = first_offset;
    let mut patch_points: Vec<(usize, i64)> = Vec::with_capacity(1);
    while pos < raw.len() {
        let hdr = parse_batch_header(&raw[pos..])?;
        let computed_crc = crc32c::crc32c(&raw[pos + 21..pos + hdr.total_len]);
        if hdr.stored_crc != computed_crc {
            return Err(ProtoError::InvalidRecordBatch(format!(
                "CRC32C mismatch at offset {pos}: header={:#010x}, computed={computed_crc:#010x}",
                hdr.stored_crc
            )));
        }
        let compression = hdr.attributes & 0x07;
        if !(0..=4).contains(&compression) {
            return Err(ProtoError::UnsupportedCompression(compression));
        }
        if (hdr.attributes & 0x20) != 0 {
            return Err(ProtoError::InvalidRecordBatch(
                "client-forged control batch rejected".into(),
            ));
        }
        if hdr.last_offset_delta < 0 {
            return Err(ProtoError::InvalidRecordBatch(format!(
                "negative last_offset_delta {}",
                hdr.last_offset_delta
            )));
        }
        if hdr.records_count < 0 {
            return Err(ProtoError::InvalidRecordBatch(format!(
                "negative records_count {}",
                hdr.records_count
            )));
        }
        patch_points.push((pos, next_offset));
        let delta = i64::from(hdr.last_offset_delta) + 1;
        next_offset = next_offset
            .checked_add(delta)
            .ok_or_else(|| ProtoError::InvalidRecordBatch("base_offset overflow".into()))?;
        pos += hdr.total_len;
    }

    // Pass 2: patch baseOffset (bytes 0..8) in-place without touching CRC.
    let mut buf = match raw.try_into_mut() {
        Ok(m) => m,
        Err(b) => BytesMut::from(b.as_ref()),
    };
    for (batch_pos, assigned_offset) in patch_points {
        buf[batch_pos..batch_pos + 8].copy_from_slice(&assigned_offset.to_be_bytes());
    }

    Ok((buf.freeze(), next_offset - first_offset))
}

/// Decodes the Kafka `RequestHeader` from a framed payload (excluding the 4-byte length prefix).
pub fn decode_request_header(buf: &mut Bytes) -> Result<(ApiKey, RequestHeader), ProtoError> {
    if buf.len() < 4 {
        return Err(ProtoError::Decode("frame shorter than 4 bytes".into()));
    }
    let api_key_raw = i16::from_be_bytes([buf[0], buf[1]]);
    let api_version = i16::from_be_bytes([buf[2], buf[3]]);
    let api_key =
        ApiKey::try_from(api_key_raw).map_err(|_| ProtoError::UnsupportedApiKey(api_key_raw))?;
    // Per KIP-511, newer clients may probe `ApiVersions` with v4+; all v3+ requests use
    // RequestHeader v2, so clamp to v3 for header decoding and let the handler reply with v0.
    let header_api_version = if api_key == ApiKey::ApiVersions && api_version > 3 {
        3
    } else {
        api_version
    };
    let header_version = api_key.request_header_version(header_api_version);
    let header = RequestHeader::decode(buf, header_version)
        .map_err(|e| ProtoError::Decode(e.to_string()))?;
    Ok((api_key, header))
}

/// Encodes a Kafka response with its 4-byte big-endian length prefix and `ResponseHeader`,
/// pre-sizing the output buffer accurately via `Encodable::compute_size`.
pub fn encode_response<R: Encodable + HeaderVersion>(
    correlation_id: i32,
    api_version: i16,
    response: &R,
) -> Result<Bytes, ProtoError> {
    let header_version = R::header_version(api_version);
    let header = ResponseHeader::default().with_correlation_id(correlation_id);
    let exact_payload = header
        .compute_size(header_version)
        .and_then(|h| response.compute_size(api_version).map(|r| h + r))
        .unwrap_or(128);
    let mut out = BytesMut::with_capacity(4usize.saturating_add(exact_payload));
    out.put_i32(0);
    header
        .encode(&mut out, header_version)
        .map_err(|e| ProtoError::Encode(e.to_string()))?;
    response
        .encode(&mut out, api_version)
        .map_err(|e| ProtoError::Encode(e.to_string()))?;
    let payload_len = i32::try_from(out.len() - 4)
        .map_err(|_| ProtoError::Encode("response exceeds i32::MAX bytes".into()))?;
    out[0..4].copy_from_slice(&payload_len.to_be_bytes());
    Ok(out.freeze())
}

/// Recompresses a single uncompressed v2 Kafka `RecordBatch` using `codec`
/// (`0 = none, 1 = gzip, 2 = snappy, 3 = lz4, 4 = zstd`), updating `attributes`,
/// `batchLength`, and CRC32C while preserving timestamps and producer metadata.
pub fn recompress_record_batch(raw: &[u8], codec: i16) -> Result<Bytes, ProtoError> {
    use std::io::Write;
    let hdr = parse_batch_header(raw)?;
    if hdr.total_len != raw.len() {
        return Err(ProtoError::InvalidRecordBatch(
            "recompress_record_batch requires a single RecordBatch".into(),
        ));
    }
    if (hdr.attributes & 0x07) != 0 {
        return Err(ProtoError::InvalidRecordBatch(
            "recompress_record_batch requires uncompressed input".into(),
        ));
    }
    if !(0..=4).contains(&codec) {
        return Err(ProtoError::UnsupportedCompression(codec));
    }
    if codec == 0 {
        return Ok(Bytes::copy_from_slice(raw));
    }
    let raw_records = &raw[RECORD_BATCH_V2_HEADER_LEN..hdr.total_len];
    let compressed: Vec<u8> = match codec {
        1 => {
            let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            enc.write_all(raw_records)
                .map_err(|e| ProtoError::Encode(e.to_string()))?;
            enc.finish()
                .map_err(|e| ProtoError::Encode(e.to_string()))?
        }
        2 => snap::raw::Encoder::new()
            .compress_vec(raw_records)
            .map_err(|e| ProtoError::Encode(e.to_string()))?,
        3 => {
            let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
            enc.write_all(raw_records)
                .map_err(|e| ProtoError::Encode(e.to_string()))?;
            enc.finish()
                .map_err(|e| ProtoError::Encode(e.to_string()))?
        }
        4 => zstd::stream::encode_all(raw_records, 1)
            .map_err(|e| ProtoError::Encode(e.to_string()))?,
        _ => unreachable!(),
    };
    let mut out = BytesMut::with_capacity(RECORD_BATCH_V2_HEADER_LEN + compressed.len());
    out.put_slice(&raw[0..21]); // baseOffset + placeholder batchLen + leaderEpoch + magic + placeholder crc
    let new_attr = (hdr.attributes & !0x07) | codec;
    out.put_i16(new_attr);
    out.put_slice(&raw[23..RECORD_BATCH_V2_HEADER_LEN]);
    out.put_slice(&compressed);
    finalize_batch_frame(&mut out)?;
    Ok(out.freeze())
}

/// Builds a minimal valid `RecordBatch` v2 containing a single uncompressed record
/// (useful for tests and built-in benchmarks).
pub fn build_single_record_batch(base_offset: i64, key: &[u8], value: &[u8]) -> Bytes {
    build_single_record_batch_full(base_offset, 0, Some(key), Some(value))
}

/// Builds a valid `RecordBatch` v2 preserving exact `timestamp` and `Option<&[u8]>`
/// null-vs-empty semantics for `key` and `value` (used by Parquet cold-read replay).
/// Writes directly into a single pre-sized `BytesMut` with zero intermediate copies.
pub fn build_single_record_batch_full(
    base_offset: i64,
    timestamp: i64,
    key: Option<&[u8]>,
    value: Option<&[u8]>,
) -> Bytes {
    let key_part_len = match key {
        Some(k) => varint_len(k.len() as i64) + k.len(),
        None => varint_len(-1),
    };
    let val_part_len = match value {
        Some(v) => varint_len(v.len() as i64) + v.len(),
        None => varint_len(-1),
    };
    // attributes(1) + tsDelta(1) + offsetDelta(1) + key + value + headersCount(1)
    let rec_body_len = 1 + 1 + 1 + key_part_len + val_part_len + 1;
    let rec_total_len = varint_len(rec_body_len as i64) + rec_body_len;

    let mut out = BytesMut::with_capacity(RECORD_BATCH_V2_HEADER_LEN + rec_total_len);
    out.put_i64(base_offset);
    out.put_i32(0); // batchLength placeholder
    out.put_i32(0); // partitionLeaderEpoch
    out.put_u8(2); // magic = 2
    out.put_u32(0); // crc placeholder
    out.put_i16(0); // attributes (uncompressed)
    out.put_i32(0); // lastOffsetDelta (1 record -> delta 0)
    out.put_i64(timestamp); // baseTimestamp
    out.put_i64(timestamp); // maxTimestamp
    out.put_i64(-1); // producerId
    out.put_i16(-1); // producerEpoch
    out.put_i32(-1); // baseSequence
    out.put_i32(1); // recordsCount = 1

    put_varint(&mut out, rec_body_len as i64);
    out.put_u8(0); // record attributes
    put_varint(&mut out, 0); // timestampDelta
    put_varint(&mut out, 0); // offsetDelta
    put_opt_bytes(&mut out, key);
    put_opt_bytes(&mut out, value);
    put_varint(&mut out, 0); // headersCount

    finalize_batch_frame(&mut out).expect("single record batch exceeds i32::MAX");
    out.freeze()
}

/// Builds a single-record Kafka `RecordBatch` v2 with explicit idempotent
/// `(producer_id, producer_epoch, base_sequence)` and compression codec.
/// For standard codecs `1..=4`, the record payload is genuinely compressed;
/// invalid codec values (e.g. `5`) are stamped into attributes for negative-path testing.
pub fn build_idempotent_record_batch(
    base_offset: i64,
    key: &[u8],
    value: &[u8],
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    compression_codec: i16,
) -> Bytes {
    let mut b = BytesMut::from(build_single_record_batch(base_offset, key, value).as_ref());
    b[43..51].copy_from_slice(&producer_id.to_be_bytes());
    b[51..53].copy_from_slice(&producer_epoch.to_be_bytes());
    b[53..57].copy_from_slice(&base_sequence.to_be_bytes());
    if (1..=4).contains(&compression_codec) {
        finalize_batch_frame(&mut b).expect("batch size");
        return recompress_record_batch(&b, compression_codec).expect("valid codec recompression");
    }
    b[21..23].copy_from_slice(&(compression_codec & 0x07).to_be_bytes());
    finalize_batch_frame(&mut b).expect("batch size");
    b.freeze()
}

/// A single decoded record extracted from a Kafka `RecordBatch` v2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedRecord {
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
}

/// Decodes one or more concatenated Kafka `RecordBatch` v2 frames (all 5 standard
/// compression codecs, bounded against decompression bombs) into [`DecodedRecord`]s
/// (used by Lakehouse Parquet compaction). Control batches (`attributes & 0x20`) are skipped.
pub fn decode_record_batches(raw: &[u8]) -> Result<Vec<DecodedRecord>, ProtoError> {
    let mut out = Vec::new();
    let mut pos = 0usize;

    while pos < raw.len() {
        let hdr = parse_batch_header(&raw[pos..])?;
        if (hdr.attributes & 0x20) != 0 {
            pos += hdr.total_len;
            continue;
        }
        if hdr.records_count < 0 {
            return Err(ProtoError::InvalidRecordBatch(format!(
                "negative records_count {}",
                hdr.records_count
            )));
        }

        let body_raw = &raw[pos + RECORD_BATCH_V2_HEADER_LEN..pos + hdr.total_len];
        let decompressed: Vec<u8>;
        let records_buf: &[u8] = match hdr.attributes & 0x07 {
            0 => body_raw,
            1 => {
                decompressed = read_bounded(
                    flate2::read::GzDecoder::new(body_raw),
                    MAX_DECOMPRESSED_BATCH_BYTES,
                    "gzip",
                )?;
                &decompressed
            }
            2 => {
                decompressed = decode_kafka_snappy(body_raw)?;
                &decompressed
            }
            3 => {
                decompressed = read_bounded(
                    lz4_flex::frame::FrameDecoder::new(body_raw),
                    MAX_DECOMPRESSED_BATCH_BYTES,
                    "lz4",
                )?;
                &decompressed
            }
            4 => {
                let dec = zstd::stream::Decoder::new(body_raw).map_err(|e| {
                    ProtoError::InvalidRecordBatch(format!("zstd init failed: {e}"))
                })?;
                decompressed = read_bounded(dec, MAX_DECOMPRESSED_BATCH_BYTES, "zstd")?;
                &decompressed
            }
            other => return Err(ProtoError::UnsupportedCompression(other)),
        };

        let is_log_append_time = (hdr.attributes & 0x08) != 0;
        out.reserve((hdr.records_count as usize).min(4096));
        let mut rec_pos = 0usize;
        for _ in 0..hdr.records_count {
            let rec_len_i = read_varint(records_buf, &mut rec_pos)?;
            if rec_len_i < 0 {
                return Err(ProtoError::InvalidRecordBatch(format!(
                    "negative record length {rec_len_i}"
                )));
            }
            let rec_len = rec_len_i as usize;
            if rec_len > records_buf.len() - rec_pos {
                return Err(ProtoError::InvalidRecordBatch(
                    "truncated record body".into(),
                ));
            }
            let rec_slice = &records_buf[rec_pos..rec_pos + rec_len];
            rec_pos += rec_len;
            if rec_slice.is_empty() {
                return Err(ProtoError::InvalidRecordBatch(
                    "truncated record attributes".into(),
                ));
            }
            let mut rpos = 1usize; // skip record attributes
            let ts_delta = read_varint(rec_slice, &mut rpos)?;
            let offset_delta = read_varint(rec_slice, &mut rpos)?;
            let key = read_opt_bytes(rec_slice, &mut rpos, "key")?;
            let value = read_opt_bytes(rec_slice, &mut rpos, "value")?;
            let offset = hdr
                .base_offset
                .checked_add(offset_delta)
                .ok_or_else(|| ProtoError::InvalidRecordBatch("record offset overflow".into()))?;
            let timestamp = if is_log_append_time {
                hdr.max_timestamp
            } else {
                hdr.base_timestamp.checked_add(ts_delta).ok_or_else(|| {
                    ProtoError::InvalidRecordBatch("record timestamp overflow".into())
                })?
            };
            out.push(DecodedRecord {
                offset,
                timestamp,
                key,
                value,
            });
        }
        pos += hdr.total_len;
    }

    Ok(out)
}

fn read_opt_bytes(
    rec_slice: &[u8],
    pos: &mut usize,
    field: &str,
) -> Result<Option<Bytes>, ProtoError> {
    let len_i = read_varint(rec_slice, pos)?;
    if len_i == -1 {
        return Ok(None);
    }
    if len_i < -1 {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "invalid negative record {field} length {len_i}"
        )));
    }
    let len = len_i as usize;
    if len > rec_slice.len() - *pos {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "record {field} exceeds record bounds"
        )));
    }
    let bytes = Bytes::copy_from_slice(&rec_slice[*pos..*pos + len]);
    *pos += len;
    Ok(Some(bytes))
}

fn put_opt_bytes(out: &mut BytesMut, val: Option<&[u8]>) {
    match val {
        Some(b) => {
            put_varint(out, b.len() as i64);
            out.put_slice(b);
        }
        None => put_varint(out, -1),
    }
}

fn read_bounded<R: std::io::Read>(
    reader: R,
    max_bytes: usize,
    codec: &str,
) -> Result<Vec<u8>, ProtoError> {
    use std::io::Read;
    let mut out = Vec::new();
    reader
        .take((max_bytes as u64).saturating_add(1))
        .read_to_end(&mut out)
        .map_err(|e| ProtoError::InvalidRecordBatch(format!("{codec} decode failed: {e}")))?;
    if out.len() > max_bytes {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "{codec} decompressed payload exceeds {max_bytes} byte cap"
        )));
    }
    Ok(out)
}

fn decompress_snappy_chunk(
    dec: &mut snap::raw::Decoder,
    raw_chunk: &[u8],
    out: &mut Vec<u8>,
) -> Result<(), ProtoError> {
    let expected = snap::raw::decompress_len(raw_chunk).map_err(|e| {
        ProtoError::InvalidRecordBatch(format!("snappy length header invalid: {e}"))
    })?;
    if out.len().saturating_add(expected) > MAX_DECOMPRESSED_BATCH_BYTES {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "snappy decompressed payload exceeds {MAX_DECOMPRESSED_BATCH_BYTES} byte cap"
        )));
    }
    // Snappy max theoretical expansion is ~21.33x (3-byte copy-2 -> 64B); reject forged headers.
    if expected > raw_chunk.len().saturating_mul(22).max(64) {
        return Err(ProtoError::InvalidRecordBatch(format!(
            "snappy declared length {expected} exceeds max expansion for {} input bytes",
            raw_chunk.len()
        )));
    }
    let start = out.len();
    out.resize(start + expected, 0);
    let written = dec
        .decompress(raw_chunk, &mut out[start..])
        .map_err(|e| ProtoError::InvalidRecordBatch(format!("snappy decode failed: {e}")))?;
    out.truncate(start + written);
    Ok(())
}

fn decode_kafka_snappy(input: &[u8]) -> Result<Vec<u8>, ProtoError> {
    // Kafka clients (including Java & franz-go) commonly wrap Snappy in xerial framing:
    // 8-byte magic `\x82SNAPPY\x00`, 4-byte version, 4-byte compat, then [4-byte chunk_len + raw snappy]*.
    const XERIAL_MAGIC: &[u8; 8] = b"\x82SNAPPY\x00";
    let mut out = Vec::new();
    let mut dec = snap::raw::Decoder::new();
    if input.len() >= 16 && &input[..8] == XERIAL_MAGIC {
        let mut pos = 16usize;
        while pos < input.len() {
            if input.len() - pos < 4 {
                return Err(ProtoError::InvalidRecordBatch(
                    "truncated xerial snappy chunk length".into(),
                ));
            }
            let chunk_len = be_u32(input, pos) as usize;
            pos += 4;
            if chunk_len > input.len() - pos {
                return Err(ProtoError::InvalidRecordBatch(
                    "truncated xerial snappy chunk body".into(),
                ));
            }
            decompress_snappy_chunk(&mut dec, &input[pos..pos + chunk_len], &mut out)?;
            pos += chunk_len;
        }
    } else {
        decompress_snappy_chunk(&mut dec, input, &mut out)?;
    }
    Ok(out)
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Result<i64, ProtoError> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        if *pos >= buf.len() {
            return Err(ProtoError::InvalidRecordBatch(
                "unexpected EOF in varint".into(),
            ));
        }
        let byte = buf[*pos];
        *pos += 1;
        if shift == 63 && byte > 1 {
            return Err(ProtoError::InvalidRecordBatch("varint overflow".into()));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift >= 64 {
            return Err(ProtoError::InvalidRecordBatch("varint overflow".into()));
        }
    }
    Ok(((value >> 1) as i64) ^ (-((value & 1) as i64)))
}

/// Reads the `baseOffset` of a `RecordBatch` v2.
pub fn record_batch_base_offset(raw: &[u8]) -> Option<i64> {
    raw.get(..8)
        .and_then(|s| s.try_into().ok())
        .map(i64::from_be_bytes)
}

fn varint_len(val: i64) -> usize {
    let mut zigzag = ((val << 1) ^ (val >> 63)) as u64;
    let mut n = 1usize;
    while zigzag >= 0x80 {
        zigzag >>= 7;
        n += 1;
    }
    n
}

fn put_varint(buf: &mut BytesMut, val: i64) {
    let mut zigzag = ((val << 1) ^ (val >> 63)) as u64;
    loop {
        let mut byte = (zigzag & 0x7f) as u8;
        zigzag >>= 7;
        if zigzag != 0 {
            byte |= 0x80;
        }
        buf.put_u8(byte);
        if zigzag == 0 {
            break;
        }
    }
}

/// Reads a single 4-byte length-prefixed frame from `buf` if complete, immediately
/// rejecting negative, zero, or oversized (`> max_bytes`) length prefixes to prevent OOM.
pub fn try_split_frame_bounded(
    buf: &mut BytesMut,
    max_bytes: usize,
) -> Result<Option<Bytes>, ProtoError> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if len <= 0 || (len as usize) > max_bytes {
        return Err(ProtoError::Decode(format!(
            "invalid Kafka frame length {len} (max {max_bytes})"
        )));
    }
    let needed = 4 + len as usize;
    if buf.len() < needed {
        buf.reserve(needed - buf.len());
        return Ok(None);
    }
    buf.advance(4);
    Ok(Some(buf.split_to(len as usize).freeze()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn patch_offsets_preserves_crc_and_counts_records() {
        let b1 = build_single_record_batch(0, b"k1", b"hello");
        let b2 = build_single_record_batch(0, b"k2", b"world");
        let mut combined = BytesMut::new();
        combined.put_slice(&b1);
        combined.put_slice(&b2);

        let (patched, count) = patch_record_batch_offsets(combined.freeze(), 100).unwrap();
        assert_eq!(count, 2);
        assert_eq!(record_batch_base_offset(&patched[..b1.len()]), Some(100));
        assert_eq!(record_batch_base_offset(&patched[b1.len()..]), Some(101));
        // CRC bytes (17..21) must remain identical.
        assert_eq!(&patched[17..21], &b1[17..21]);
    }

    #[test]
    fn corrupt_crc_batch_is_rejected() {
        let mut raw = BytesMut::from(build_single_record_batch(0, b"k", b"payload").as_ref());
        // Flip a bit inside the payload (covered by CRC32C).
        let last = raw.len() - 1;
        raw[last] ^= 0x01;
        let err = patch_record_batch_offsets(raw.freeze(), 0).unwrap_err();
        assert!(err.to_string().contains("CRC32C mismatch"));
    }

    /// Helper to construct a valid compressed `RecordBatch` v2 for any of the 5 standard codecs.
    fn build_compressed_batch(codec: i16, xerial_snappy: bool, key: &[u8], value: &[u8]) -> Bytes {
        use std::io::Write;
        let uncompressed = build_single_record_batch(0, key, value);
        let raw_records = &uncompressed[RECORD_BATCH_V2_HEADER_LEN..];
        let compressed: Vec<u8> = match codec {
            0 => raw_records.to_vec(),
            1 => {
                let mut enc =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                enc.write_all(raw_records).unwrap();
                enc.finish().unwrap()
            }
            2 if xerial_snappy => {
                let chunk = snap::raw::Encoder::new().compress_vec(raw_records).unwrap();
                let mut out = Vec::new();
                out.extend_from_slice(b"\x82SNAPPY\x00");
                out.extend_from_slice(&1u32.to_be_bytes());
                out.extend_from_slice(&1u32.to_be_bytes());
                out.extend_from_slice(&(chunk.len() as u32).to_be_bytes());
                out.extend_from_slice(&chunk);
                out
            }
            2 => snap::raw::Encoder::new().compress_vec(raw_records).unwrap(),
            3 => {
                let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
                enc.write_all(raw_records).unwrap();
                enc.finish().unwrap()
            }
            4 => zstd::stream::encode_all(raw_records, 1).unwrap(),
            _ => unreachable!(),
        };

        let mut crc_body = BytesMut::with_capacity(40 + compressed.len());
        crc_body.put_i16(codec);
        crc_body.put_i32(0); // lastOffsetDelta
        crc_body.put_i64(12345); // baseTimestamp
        crc_body.put_i64(12345); // maxTimestamp
        crc_body.put_i64(-1); // producerId
        crc_body.put_i16(-1); // producerEpoch
        crc_body.put_i32(-1); // baseSequence
        crc_body.put_i32(1); // recordsCount
        crc_body.put_slice(&compressed);

        let crc = crc32c::crc32c(&crc_body);
        let batch_len = (4 + 1 + 4 + crc_body.len()) as i32;
        let mut out = BytesMut::with_capacity(12 + batch_len as usize);
        out.put_i64(0);
        out.put_i32(batch_len);
        out.put_i32(0);
        out.put_u8(2);
        out.put_u32(crc);
        out.put_slice(&crc_body);
        out.freeze()
    }

    #[test]
    fn all_five_codecs_round_trip_and_malformed_inputs_never_panic() {
        let cases = [
            (0, false, "none"),
            (1, false, "gzip"),
            (2, false, "snappy-raw"),
            (2, true, "snappy-xerial"),
            (3, false, "lz4"),
            (4, false, "zstd"),
        ];
        for (codec, xerial, label) in cases {
            let val = format!("payload-{label}-{}", "x".repeat(256));
            let batch = build_compressed_batch(codec, xerial, b"k", val.as_bytes());
            let (patched, count) = patch_record_batch_offsets(batch, 42).unwrap();
            assert_eq!(count, 1, "codec {label}");
            let decoded = decode_record_batches(&patched).unwrap();
            assert_eq!(decoded.len(), 1, "codec {label}");
            assert_eq!(decoded[0].offset, 42, "codec {label}");
            assert_eq!(decoded[0].key.as_deref(), Some(b"k".as_slice()));
            assert_eq!(decoded[0].value.as_deref(), Some(val.as_bytes()));
        }

        // Malformed varint key_len exceeding record bounds must return Err, never panic.
        let mut bad_rec_body = BytesMut::new();
        bad_rec_body.put_u8(0); // attributes
        put_varint(&mut bad_rec_body, 0); // ts_delta
        put_varint(&mut bad_rec_body, 0); // offset_delta
        put_varint(&mut bad_rec_body, 999_999); // bogus key_len > rec_end
        let mut bad_rec = BytesMut::new();
        put_varint(&mut bad_rec, bad_rec_body.len() as i64);
        bad_rec.put_slice(&bad_rec_body);
        let mut crc_body = BytesMut::new();
        crc_body.put_i16(0);
        crc_body.put_i32(0);
        crc_body.put_i64(0);
        crc_body.put_i64(0);
        crc_body.put_i64(-1);
        crc_body.put_i16(-1);
        crc_body.put_i32(-1);
        crc_body.put_i32(1);
        crc_body.put_slice(&bad_rec);
        let crc = crc32c::crc32c(&crc_body);
        let mut frame = BytesMut::new();
        frame.put_i64(0);
        frame.put_i32((4 + 1 + 4 + crc_body.len()) as i32);
        frame.put_i32(0);
        frame.put_u8(2);
        frame.put_u32(crc);
        frame.put_slice(&crc_body);
        assert!(decode_record_batches(&frame).is_err());

        // Truncated/corrupt compressed payloads must return Err, never panic.
        for codec in [1i16, 2, 3, 4] {
            let mut crc_body = BytesMut::new();
            crc_body.put_i16(codec);
            crc_body.put_i32(0);
            crc_body.put_i64(0);
            crc_body.put_i64(0);
            crc_body.put_i64(-1);
            crc_body.put_i16(-1);
            crc_body.put_i32(-1);
            crc_body.put_i32(1);
            crc_body.put_slice(b"\x82SNAPPY\x00\x00\x00\x00\x01\x00\x00\x00\x01\xff\xff\xff\xff");
            let crc = crc32c::crc32c(&crc_body);
            let mut frame = BytesMut::new();
            frame.put_i64(0);
            frame.put_i32((4 + 1 + 4 + crc_body.len()) as i32);
            frame.put_i32(0);
            frame.put_u8(2);
            frame.put_u32(crc);
            frame.put_slice(&crc_body);
            assert!(decode_record_batches(&frame).is_err());
        }
    }

    #[test]
    fn recompress_framing_header_and_meta_boundary_mutant_killers() {
        // 1. `recompress_record_batch` across all 5 codecs + short/invalid rejection.
        let src = build_single_record_batch(10, b"rk", b"recompress-value-payload-0123456789");
        for target_codec in 0i16..=4 {
            let recompressed = recompress_record_batch(&src, target_codec).unwrap();
            let meta = inspect_record_batch_meta(&recompressed).unwrap();
            assert_eq!(meta.compression, target_codec);
            let recs = decode_record_batches(&recompressed).unwrap();
            assert_eq!(recs.len(), 1);
            assert_eq!(recs[0].offset, 10);
            assert_eq!(recs[0].key.as_deref(), Some(b"rk".as_slice()));
            assert_eq!(
                recs[0].value.as_deref(),
                Some(b"recompress-value-payload-0123456789".as_slice())
            );
        }
        assert!(recompress_record_batch(&src[..60], 1).is_err());
        assert!(recompress_record_batch(&src, 5).is_err());

        // 2. `inspect_record_batch_meta` short input returns Err; idempotent batch returns exact fields.
        assert!(inspect_record_batch_meta(&src[..60]).is_err());
        let idem = build_idempotent_record_batch(7, b"ik", b"iv", 99, 3, 12, 0);
        let idem_meta = inspect_record_batch_meta(&idem).unwrap();
        assert_eq!(idem_meta.producer_id, 99);
        assert_eq!(idem_meta.producer_epoch, 3);
        assert_eq!(idem_meta.base_sequence, 12);
        assert_eq!(record_batch_base_offset(&idem), Some(7));
        assert_eq!(record_batch_base_offset(&idem[..7]), None);

        // 3. `try_split_frame_bounded` boundary & negative-length guards.
        let mut wire = BytesMut::new();
        assert_eq!(try_split_frame_bounded(&mut wire, 16).unwrap(), None);
        wire.put_slice(&[0, 0]);
        assert_eq!(try_split_frame_bounded(&mut wire, 16).unwrap(), None);
        wire.clear();
        wire.put_i32(4);
        wire.put_slice(b"ab");
        assert_eq!(try_split_frame_bounded(&mut wire, 16).unwrap(), None);
        wire.put_slice(b"cd");
        wire.put_i32(3);
        wire.put_slice(b"xyz");
        assert_eq!(
            try_split_frame_bounded(&mut wire, 4).unwrap(),
            Some(Bytes::from_static(b"abcd"))
        );
        assert_eq!(
            try_split_frame_bounded(&mut wire, 4).unwrap(),
            Some(Bytes::from_static(b"xyz"))
        );
        // Oversized frame rejected (> max_frame_bytes)
        let mut oversized = BytesMut::new();
        oversized.put_i32(5);
        oversized.put_slice(b"12345");
        assert!(try_split_frame_bounded(&mut oversized, 4).is_err());
        // Negative frame length rejected
        let mut neg = BytesMut::new();
        neg.put_i32(-1);
        assert!(try_split_frame_bounded(&mut neg, 1024).is_err());

        // 3b. P0 regression: negative batch_len on 2nd concatenated batch must return Err, never panic.
        let mut two_batches = BytesMut::from(src.as_ref());
        let mut bad_second = BytesMut::from(src.as_ref());
        bad_second[8..12].copy_from_slice(&(-1i32).to_be_bytes());
        two_batches.put_slice(&bad_second);
        assert!(patch_record_batch_offsets(two_batches.clone().freeze(), 0).is_err());
        assert!(decode_record_batches(&two_batches).is_err());

        // 3c. Control batch (attributes & 0x20): rejected on Produce patch, skipped on decode.
        let mut ctrl = BytesMut::from(src.as_ref());
        ctrl[21..23].copy_from_slice(&0x0020i16.to_be_bytes());
        finalize_batch_frame(&mut ctrl).unwrap();
        assert!(patch_record_batch_offsets(ctrl.clone().freeze(), 0).is_err());
        assert!(decode_record_batches(&ctrl).unwrap().is_empty());

        // 3d. Snappy forged length header (10-byte input declaring 64 MiB) rejected without huge alloc.
        let forged_snappy = [0x80u8, 0x80, 0x80, 0x20, 0x00]; // varint 64 MiB
        assert!(decode_kafka_snappy(&forged_snappy).is_err());

        // 3e. `read_varint` 10th-byte high-bit overflow rejected.
        let bad_varint = [0x80u8, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02];
        let mut vp = 0;
        assert!(read_varint(&bad_varint, &mut vp).is_err());

        // 4. `decode_request_header` (truncated, ApiVersions v3 -> header v1)
        //    and `encode_response`.
        let mut short_req = Bytes::from_static(&[0, 1]);
        assert!(decode_request_header(&mut short_req).is_err());
        let mut req_buf = BytesMut::new();
        let mut hdr = kafka_protocol::messages::RequestHeader::default();
        hdr.request_api_key = kafka_protocol::messages::ApiKey::ApiVersions as i16;
        hdr.request_api_version = 3;
        hdr.correlation_id = 77;
        hdr.encode(&mut req_buf, 2).unwrap();
        let mut req_bytes = req_buf.freeze();
        let (api_key, decoded_hdr) = decode_request_header(&mut req_bytes).unwrap();
        assert_eq!(api_key, kafka_protocol::messages::ApiKey::ApiVersions);
        assert_eq!(decoded_hdr.request_api_version, 3);
        assert_eq!(decoded_hdr.correlation_id, 77);

        let resp_body = kafka_protocol::messages::ApiVersionsResponse::default();
        let encoded = encode_response(77, 0, &resp_body).unwrap();
        assert!(encoded.len() > 4);
        let declared_len = i32::from_be_bytes(encoded[0..4].try_into().unwrap()) as usize;
        assert_eq!(declared_len + 4, encoded.len());
    }

    #[test]
    fn fuzz_5000_randomized_malformed_frames_and_decompression_bomb_never_panic() {
        // 1. Deterministic 5,000-iteration fuzz across all decoders & recompression paths.
        let mut rng: u64 = 0x5EED_F022_2026_0001;
        let mut next_u64 = || {
            rng = rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = rng;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let valid_seed = build_single_record_batch(0, b"fk", b"fuzz-valid-seed-payload");
        for i in 0..5_000usize {
            let mut buf = if i % 2 == 0 {
                // Mutate a valid Kafka v2 RecordBatch (flips headers, varints, codecs, lengths)
                let mut v = valid_seed.to_vec();
                let flips = 1 + (next_u64() as usize % 6);
                for _ in 0..flips {
                    let idx = next_u64() as usize % v.len();
                    v[idx] ^= (next_u64() & 0xff) as u8;
                }
                let cut = next_u64() as usize % (v.len() + 1);
                v.truncate(cut);
                v
            } else {
                // Pure random garbage bytes of length 0..160
                let len = next_u64() as usize % 160;
                (0..len).map(|_| (next_u64() & 0xff) as u8).collect()
            };
            let _ = inspect_record_batch_meta(&buf);
            let _ = decode_record_batches(&buf);
            let _ = patch_record_batch_offsets(Bytes::copy_from_slice(&buf), 10);
            let _ = recompress_record_batch(&buf, (i % 6) as i16);
            let mut b = Bytes::from(std::mem::take(&mut buf));
            let _ = decode_request_header(&mut b);
        }

        // 2. Real gzip decompression bomb (> MAX_DECOMPRESSED_BATCH_BYTES = 64 MiB from ~65 KiB input).
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        let zeros = vec![0u8; 1024 * 1024];
        for _ in 0..66 {
            enc.write_all(&zeros).unwrap();
        }
        let gz_bomb = enc.finish().unwrap();
        assert!(
            gz_bomb.len() < 512 * 1024,
            "bomb should compress to < 512 KiB"
        );
        let mut crc_body = BytesMut::new();
        crc_body.put_i16(1); // gzip
        crc_body.put_i32(0);
        crc_body.put_i64(0);
        crc_body.put_i64(0);
        crc_body.put_i64(-1);
        crc_body.put_i16(-1);
        crc_body.put_i32(-1);
        crc_body.put_i32(1);
        crc_body.put_slice(&gz_bomb);
        let crc = crc32c::crc32c(&crc_body);
        let mut frame = BytesMut::new();
        frame.put_i64(0);
        frame.put_i32((4 + 1 + 4 + crc_body.len()) as i32);
        frame.put_i32(0);
        frame.put_u8(2);
        frame.put_u32(crc);
        frame.put_slice(&crc_body);
        let err = decode_record_batches(&frame).unwrap_err();
        assert!(
            err.to_string().contains("exceeds"),
            "gzip decompression bomb MUST be rejected with size-limit error, got: {err}"
        );
    }
}
