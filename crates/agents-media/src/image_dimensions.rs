//! Pure raster image header sniffing
//! (`packages/server/src/server/agent/image-dimensions.ts`).

pub const PNG_SIGNATURE: [u8; 8] = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
pub const GIF_SIGNATURE: [u8; 4] = [0x47, 0x49, 0x46, 0x38];
pub const RIFF_SIGNATURE: [u8; 4] = [0x52, 0x49, 0x46, 0x46];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDimensions {
    pub width: u32,
    pub height: u32,
}

fn starts_with(bytes: &[u8], sig: &[u8]) -> bool {
    bytes.len() >= sig.len() && &bytes[..sig.len()] == sig
}
fn u16be(b: &[u8], off: usize) -> u32 {
    ((b[off] as u32) << 8) | b[off + 1] as u32
}
fn u16le(b: &[u8], off: usize) -> u32 {
    (b[off] as u32) | ((b[off + 1] as u32) << 8)
}
fn u32be(b: &[u8], off: usize) -> u32 {
    ((b[off] as u32) << 24)
        | ((b[off + 1] as u32) << 16)
        | ((b[off + 2] as u32) << 8)
        | (b[off + 3] as u32)
}
fn u32le(b: &[u8], off: usize) -> u32 {
    (b[off] as u32)
        | ((b[off + 1] as u32) << 8)
        | ((b[off + 2] as u32) << 16)
        | ((b[off + 3] as u32) << 24)
}
fn i32le(b: &[u8], off: usize) -> i32 {
    u32le(b, off) as i32
}

fn read_png(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 24 {
        return None;
    }
    Some(ImageDimensions {
        width: u32be(bytes, 16),
        height: u32be(bytes, 20),
    })
}
fn start_of_frame_ts(m: u8) -> bool {
    !(0xc0..=0xcf).contains(&m) && m != 0xc4 && m != 0xc8 && m != 0xcc
}
fn read_jpeg(bytes: &[u8]) -> Option<ImageDimensions> {
    let mut offset = 2usize;
    while offset + 4 <= bytes.len() {
        if bytes[offset] != 0xff {
            return None;
        }
        let marker = bytes[offset + 1];
        if marker == 0xff {
            offset += 1;
            continue;
        }
        let length = u16be(bytes, offset + 2) as usize;
        if start_of_frame_ts(marker) {
            if offset + 9 > bytes.len() {
                return None;
            }
            return Some(ImageDimensions {
                width: u16be(bytes, offset + 7),
                height: u16be(bytes, offset + 5),
            });
        }
        offset += 2 + length;
    }
    None
}
fn read_vp8(bytes: &[u8], start: usize) -> Option<ImageDimensions> {
    if start + 10 > bytes.len() {
        return None;
    }
    if bytes[start + 3] != 0x9d || bytes[start + 4] != 0x01 || bytes[start + 5] != 0x2a {
        return None;
    }
    Some(ImageDimensions {
        width: u16le(bytes, start + 6) & 0x3fff,
        height: u16le(bytes, start + 8) & 0x3fff,
    })
}
fn read_vp8l(bytes: &[u8], start: usize) -> Option<ImageDimensions> {
    if start + 5 > bytes.len() || bytes[start] != 0x2f {
        return None;
    }
    let packed = u32le(bytes, start + 1);
    Some(ImageDimensions {
        width: (packed & 0x3fff) + 1,
        height: ((packed >> 14) & 0x3fff) + 1,
    })
}
fn read_vp8x(bytes: &[u8], start: usize) -> Option<ImageDimensions> {
    if start + 10 > bytes.len() {
        return None;
    }
    let get = |i: usize| bytes[start + i] as u32;
    Some(ImageDimensions {
        width: (get(4) | (get(5) << 8) | (get(6) << 16)) + 1,
        height: (get(7) | (get(8) << 8) | (get(9) << 16)) + 1,
    })
}
fn read_webp(bytes: &[u8]) -> Option<ImageDimensions> {
    let mut offset = 12usize;
    while offset + 8 <= bytes.len() {
        let chunk_id = std::str::from_utf8(&bytes[offset..offset + 4]).unwrap_or("");
        let chunk_size = u32le(bytes, offset + 4) as usize;
        let data_start = offset + 8;
        match chunk_id {
            "VP8 " => return read_vp8(bytes, data_start),
            "VP8L" => return read_vp8l(bytes, data_start),
            "VP8X" => return read_vp8x(bytes, data_start),
            _ => {}
        }
        offset = data_start + chunk_size + (chunk_size % 2);
    }
    None
}
fn read_gif(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 10 {
        return None;
    }
    Some(ImageDimensions {
        width: u16le(bytes, 6),
        height: u16le(bytes, 8),
    })
}
fn read_bmp(bytes: &[u8]) -> Option<ImageDimensions> {
    if bytes.len() < 26 {
        return None;
    }
    if u32le(bytes, 14) == 12 {
        Some(ImageDimensions {
            width: u16le(bytes, 18),
            height: u16le(bytes, 20),
        })
    } else {
        Some(ImageDimensions {
            width: i32le(bytes, 18).unsigned_abs(),
            height: i32le(bytes, 22).unsigned_abs(),
        })
    }
}
pub fn is_webp(bytes: &[u8]) -> bool {
    starts_with(bytes, &RIFF_SIGNATURE)
        && bytes.len() >= 12
        && bytes[8..12] == [0x57, 0x45, 0x42, 0x50]
}
fn is_animated_webp(bytes: &[u8]) -> bool {
    if !is_webp(bytes) || bytes.len() < 21 {
        return false;
    }
    let chunk = std::str::from_utf8(&bytes[12..16]).unwrap_or("");
    chunk == "VP8X" && (bytes[20] & 0x02) != 0
}
pub fn is_animated_container(bytes: &[u8]) -> bool {
    starts_with(bytes, &GIF_SIGNATURE) || is_animated_webp(bytes)
}
pub fn sniff_raster_mime_type(bytes: &[u8]) -> Option<&'static str> {
    if starts_with(bytes, &PNG_SIGNATURE) {
        return Some("image/png");
    }
    if bytes.len() >= 3 && bytes[0] == 0xff && bytes[1] == 0xd8 && bytes[2] == 0xff {
        return Some("image/jpeg");
    }
    if starts_with(bytes, &GIF_SIGNATURE) {
        return Some("image/gif");
    }
    if is_webp(bytes) {
        return Some("image/webp");
    }
    None
}
pub fn read_image_dimensions(bytes: &[u8]) -> Option<ImageDimensions> {
    let dimensions = if starts_with(bytes, &PNG_SIGNATURE) {
        read_png(bytes)
    } else if starts_with(bytes, &[0xff, 0xd8]) {
        read_jpeg(bytes)
    } else if is_webp(bytes) {
        read_webp(bytes)
    } else if starts_with(bytes, &GIF_SIGNATURE) {
        read_gif(bytes)
    } else if starts_with(bytes, &[0x42, 0x4d]) {
        read_bmp(bytes)
    } else {
        None
    };
    let d = dimensions?;
    if d.width == 0 || d.height == 0 {
        None
    } else {
        Some(d)
    }
}
