//!  Compression and Decompression before writing or after reading from ISB.

use std::io::Read;

use crate::Result;
use crate::config::pipeline::isb::CompressionType;
use crate::error::Error;
use crate::pipeline::isb::error::ISBError;

/// Compress data based on the compression type.
pub(super) fn compress(compression_type: CompressionType, data: &[u8]) -> Result<Vec<u8>> {
    match compression_type {
        CompressionType::Gzip => {
            use flate2::Compression;
            use flate2::write::GzEncoder;
            use std::io::Write;

            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder.write_all(data).map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to compress message with gzip: {e}"
                )))
            })?;
            encoder.finish().map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to finish gzip compression: {e}"
                )))
            })
        }
        CompressionType::Zstd => {
            use std::io::Write;
            use zstd::Encoder;

            let mut encoder = Encoder::new(Vec::new(), 3).map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to create zstd encoder: {e:?}"
                )))
            })?;
            encoder.write_all(data).map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to compress message with zstd: {e}"
                )))
            })?;
            encoder.finish().map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to finish zstd compression: {e}"
                )))
            })
        }
        CompressionType::LZ4 => {
            use lz4rip::frame::{FrameEncoder, FrameInfo};
            use std::io::Write;

            // Block and content checksums, as the C lz4 crate's `EncoderBuilder`
            // defaults. The block size follows the message size (64 KiB up to 4 MiB),
            // so most messages are one independent block.
            let frame_info = FrameInfo::new()
                .block_checksums(true)
                .content_checksum(true);
            let mut encoder = FrameEncoder::with_frame_info(frame_info, Vec::new())
                .profile(lz4rip::Profile::Standard);
            encoder.write_all(data).map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to compress message with lz4: {e}"
                )))
            })?;
            encoder.finish().map_err(|e| {
                Error::ISB(ISBError::Encode(format!(
                    "Failed to finish lz4 compression: {e}"
                )))
            })
        }
        CompressionType::None => Ok(data.to_vec()),
    }
}

/// Decompress data based on the compression type.
pub(super) fn decompress(compression_type: CompressionType, data: &[u8]) -> Result<Vec<u8>> {
    match compression_type {
        CompressionType::Gzip => {
            use flate2::read::GzDecoder;

            let mut decoder: GzDecoder<&[u8]> = GzDecoder::new(data);
            let mut decompressed = vec![];
            decoder.read_to_end(&mut decompressed).map_err(|e| {
                Error::ISB(ISBError::Decode(format!(
                    "Failed to decompress message: {e}"
                )))
            })?;
            Ok(decompressed)
        }
        CompressionType::Zstd => {
            let mut decoder: zstd::Decoder<'static, std::io::BufReader<&[u8]>> =
                zstd::Decoder::new(data).map_err(|e| {
                    Error::ISB(ISBError::Decode(format!(
                        "Failed to create zstd decoder: {e:?}"
                    )))
                })?;
            let mut decompressed = vec![];
            decoder.read_to_end(&mut decompressed).map_err(|e| {
                Error::ISB(ISBError::Decode(format!(
                    "Failed to decompress message: {e}"
                )))
            })?;
            Ok(decompressed)
        }
        CompressionType::LZ4 => {
            let mut decoder = lz4rip::frame::FrameDecoder::new(data);
            let mut decompressed = vec![];
            decoder.read_to_end(&mut decompressed).map_err(|e| {
                Error::ISB(ISBError::Decode(format!(
                    "Failed to decompress message: {e}"
                )))
            })?;
            Ok(decompressed)
        }
        CompressionType::None => Ok(data.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::pipeline::isb::CompressionType;

    #[test]
    fn test_compress_decompress_gzip() {
        let test_data = b"Hello, World! This is a test message for gzip compression.";

        let compressed = compress(CompressionType::Gzip, test_data).unwrap();
        assert_ne!(compressed, test_data.to_vec());
        assert!(!compressed.is_empty());

        let decompressed = decompress(CompressionType::Gzip, &compressed).unwrap();
        assert_eq!(decompressed, test_data.to_vec());
    }

    #[test]
    fn test_compress_decompress_zstd() {
        let test_data = b"Hello, World! This is a test message for zstd compression.";

        let compressed = compress(CompressionType::Zstd, test_data).unwrap();
        assert_ne!(compressed, test_data.to_vec());
        assert!(!compressed.is_empty());

        let decompressed = decompress(CompressionType::Zstd, &compressed).unwrap();
        assert_eq!(decompressed, test_data.to_vec());
    }

    #[test]
    fn test_compress_decompress_lz4() {
        let test_data = b"Hello, World! This is a test message for lz4 compression.";

        let compressed = compress(CompressionType::LZ4, test_data).unwrap();
        assert_ne!(compressed, test_data.to_vec());
        assert!(!compressed.is_empty());

        let decompressed = decompress(CompressionType::LZ4, &compressed).unwrap();
        assert_eq!(decompressed, test_data.to_vec());
    }

    #[test]
    fn test_decompress_lz4_frame_from_c_lz4() {
        // Written by the C lz4 crate 1.28.1 with `EncoderBuilder` defaults (linked
        // blocks, block and content checksums), as earlier numaflow versions did.
        let frame = [
            0x04, 0x22, 0x4d, 0x18, 0x54, 0x40, 0xae, 0x36, 0x00, 0x00, 0x00, 0xef, 0x48, 0x65,
            0x6c, 0x6c, 0x6f, 0x2c, 0x20, 0x57, 0x6f, 0x72, 0x6c, 0x64, 0x21, 0x20, 0x0e, 0x00,
            0x09, 0xf0, 0x13, 0x57, 0x72, 0x69, 0x74, 0x74, 0x65, 0x6e, 0x20, 0x62, 0x79, 0x20,
            0x74, 0x68, 0x65, 0x20, 0x43, 0x20, 0x6c, 0x7a, 0x34, 0x20, 0x63, 0x72, 0x61, 0x74,
            0x65, 0x20, 0x31, 0x2e, 0x32, 0x38, 0x2e, 0x31, 0x2e, 0xc5, 0x90, 0x20, 0x8f, 0x00,
            0x00, 0x00, 0x00, 0x6a, 0xee, 0x29, 0xee,
        ];

        let decompressed = decompress(CompressionType::LZ4, &frame).unwrap();
        assert_eq!(
            decompressed,
            b"Hello, World! Hello, World! Hello, World! Written by the C lz4 crate 1.28.1."
        );
    }

    #[test]
    fn test_compress_decompress_empty_payload_gzip() {
        let test_data = vec![];

        let compressed = compress(CompressionType::Gzip, &test_data).unwrap();
        let decompressed = decompress(CompressionType::Gzip, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_compress_decompress_empty_payload_zstd() {
        let test_data = vec![];

        let compressed = compress(CompressionType::Zstd, &test_data).unwrap();
        let decompressed = decompress(CompressionType::Zstd, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_compress_decompress_empty_payload_lz4() {
        let test_data = vec![];

        let compressed = compress(CompressionType::LZ4, &test_data).unwrap();
        let decompressed = decompress(CompressionType::LZ4, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_decompress_invalid_lz4_data() {
        let invalid_data = b"This is not lz4 compressed data".to_vec();

        let result = decompress(CompressionType::LZ4, &invalid_data);
        assert!(result.is_err());

        if let Err(Error::ISB(isb_err)) = result {
            let msg = isb_err.to_string();
            assert!(
                msg.contains("Failed to create lz4 decoder")
                    || msg.contains("Failed to decompress message")
            );
        } else {
            panic!("Expected ISB error with lz4 message");
        }
    }

    #[test]
    fn test_decompress_truncated_gzip_data() {
        let test_data = b"Hello, World! This is a test message for gzip compression.";

        // First compress the data properly
        let compressed = compress(CompressionType::Gzip, test_data).unwrap();

        // Then truncate the compressed data to simulate corruption
        let mut truncated_data = compressed;
        truncated_data.truncate(truncated_data.len() / 2);

        let result = decompress(CompressionType::Gzip, &truncated_data);

        assert!(result.is_err());
        if let Err(Error::ISB(isb_err)) = result {
            let msg = isb_err.to_string();
            assert!(msg.contains("Failed to decompress message"));
        } else {
            panic!("Expected ISB error with decompression message");
        }
    }

    #[test]
    fn test_compress_decompress_binary_data_zstd() {
        // Create binary test data with various byte values
        let test_data: Vec<u8> = (0..=255).collect();

        let compressed = compress(CompressionType::Zstd, &test_data).unwrap();
        let decompressed = decompress(CompressionType::Zstd, &compressed).unwrap();

        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_round_trip_all_compression_types() {
        let test_data = b"This is a comprehensive test for all compression types with various characters: !@#$%^&*()_+-=[]{}|;':\",./<>?`~".to_vec();

        let compression_types = vec![
            CompressionType::None,
            CompressionType::Gzip,
            CompressionType::Zstd,
            CompressionType::LZ4,
        ];

        for compression_type in compression_types {
            let compressed = compress(compression_type, &test_data).unwrap();
            let decompressed = decompress(compression_type, &compressed).unwrap();
            assert_eq!(
                decompressed, test_data,
                "Failed for compression type: {:?}",
                compression_type
            );
        }
    }

    #[test]
    fn test_decompress_truncated_zstd_data() {
        let test_data = b"Hello, World! This is a test message for zstd compression.";

        // First compress the data properly
        let compressed = compress(CompressionType::Zstd, test_data).unwrap();

        // Then truncate the compressed data to simulate corruption
        let mut truncated_data = compressed;
        truncated_data.truncate(truncated_data.len() / 2);

        let result = decompress(CompressionType::Zstd, &truncated_data);

        assert!(result.is_err());
        if let Err(Error::ISB(isb_err)) = result {
            let msg = isb_err.to_string();
            assert!(msg.contains("Failed to decompress message"));
        } else {
            panic!("Expected ISB error with decompression message");
        }
    }

    #[test]
    fn test_decompress_invalid_zstd_data() {
        let invalid_data = b"This is not zstd compressed data".to_vec();

        let result = decompress(CompressionType::Zstd, &invalid_data);
        assert!(result.is_err());

        if let Err(Error::ISB(isb_err)) = result {
            let msg = isb_err.to_string();
            assert!(msg.contains("Failed to decompress message"));
        } else {
            panic!("Expected ISB error with zstd message");
        }
    }

    #[test]
    fn test_decompress_invalid_gzip_data() {
        let invalid_data = b"This is not gzip compressed data".to_vec();

        let result = decompress(CompressionType::Gzip, &invalid_data);
        assert!(result.is_err());

        if let Err(Error::ISB(isb_err)) = result {
            let msg = isb_err.to_string();
            assert!(msg.contains("Failed to decompress message"));
        } else {
            panic!("Expected ISB error with gzip message");
        }
    }

    #[test]
    fn test_compress_large_data_gzip() {
        // Test with larger data to ensure compression actually reduces size
        let test_data = vec![b'A'; 10000];

        let compressed = compress(CompressionType::Gzip, &test_data).unwrap();
        assert!(
            compressed.len() < test_data.len(),
            "Compressed data should be smaller"
        );

        let decompressed = decompress(CompressionType::Gzip, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_compress_large_data_zstd() {
        // Test with larger data to ensure compression actually reduces size
        let test_data = vec![b'B'; 10000];

        let compressed = compress(CompressionType::Zstd, &test_data).unwrap();
        assert!(
            compressed.len() < test_data.len(),
            "Compressed data should be smaller"
        );

        let decompressed = decompress(CompressionType::Zstd, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }

    #[test]
    fn test_compress_large_data_lz4() {
        // Test with larger data to ensure compression actually reduces size
        let test_data = vec![b'C'; 10000];

        let compressed = compress(CompressionType::LZ4, &test_data).unwrap();
        assert!(
            compressed.len() < test_data.len(),
            "Compressed data should be smaller"
        );

        let decompressed = decompress(CompressionType::LZ4, &compressed).unwrap();
        assert_eq!(decompressed, test_data);
    }
}
