//! Pictures sized to travel: every peer gets a document's pictures in single network messages.

use image::codecs::jpeg::JpegEncoder;
use image::imageops::FilterType;
use image::{DynamicImage, ImageReader, RgbaImage};
use nool_module::import::IMAGE_MAX;

/// The widths tried, widest first. Documents show pictures at most ~900 px wide, on 2x screens.
const EDGES: [u32; 8] = [1800, 1500, 1200, 1000, 800, 600, 400, 250];

/// `bytes` as they are when they fit, else the largest rendering that does: diagrams as
/// 256-color PNGs, which keeps their lines and lettering clean; photos as JPEGs.
pub fn fit(bytes: &[u8]) -> Result<Vec<u8>, String> {
    if bytes.len() <= IMAGE_MAX && (bytes.starts_with(b"\x89PNG") || bytes.starts_with(b"\xff\xd8")) {
        return Ok(bytes.to_vec());
    }
    let mut reader = ImageReader::new(std::io::Cursor::new(bytes)).with_guessed_format().map_err(|e| e.to_string())?;
    reader.limits(image::Limits::default());
    let image = reader.decode().map_err(|e| e.to_string())?;
    for edge in EDGES {
        let small = if image.width().max(image.height()) > edge {
            image.resize(edge, edge, FilterType::Lanczos3)
        } else {
            image.clone()
        };
        let png = palette_png(&small.to_rgba8())?;
        if png.len() <= IMAGE_MAX {
            return Ok(png);
        }
        // A picture this busy at this size is a photo; a smaller diagram would lose more.
        for quality in [88, 75] {
            let jpeg = jpeg(&small, quality)?;
            if jpeg.len() <= IMAGE_MAX {
                return Ok(jpeg);
            }
        }
    }
    Err("does not fit at any size".into())
}

fn jpeg(image: &DynamicImage, quality: u8) -> Result<Vec<u8>, String> {
    // On white: see-through diagrams are drawn for a page.
    let rgba = image.to_rgba8();
    let mut rgb = image::RgbImage::new(rgba.width(), rgba.height());
    for (to, from) in rgb.pixels_mut().zip(rgba.pixels()) {
        let a = u32::from(from[3]);
        to.0 = [0, 1, 2].map(|i| ((u32::from(from[i]) * a + 255 * (255 - a)) / 255) as u8);
    }
    let mut out = Vec::new();
    JpegEncoder::new_with_quality(&mut out, quality).encode_image(&rgb).map_err(|e| e.to_string())?;
    Ok(out)
}

fn palette_png(image: &RgbaImage) -> Result<Vec<u8>, String> {
    let quant = color_quant::NeuQuant::new(3, 256, image.as_raw());
    let indices: Vec<u8> = image.as_raw().chunks_exact(4).map(|p| quant.index_of(p) as u8).collect();
    let (mut colors, mut alpha) = (Vec::new(), Vec::new());
    for c in quant.color_map_rgba().chunks_exact(4) {
        colors.extend_from_slice(&c[..3]);
        alpha.push(c[3]);
    }
    let mut out = Vec::new();
    let mut enc = png::Encoder::new(&mut out, image.width(), image.height());
    enc.set_color(png::ColorType::Indexed);
    enc.set_depth(png::BitDepth::Eight);
    enc.set_palette(colors);
    enc.set_trns(alpha);
    enc.set_compression(png::Compression::High);
    let mut w = enc.write_header().map_err(|e| e.to_string())?;
    w.write_image_data(&indices).map_err(|e| e.to_string())?;
    w.finish().map_err(|e| e.to_string())?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn png_of(image: &RgbaImage) -> Vec<u8> {
        let mut out = std::io::Cursor::new(Vec::new());
        image.write_to(&mut out, image::ImageFormat::Png).unwrap();
        out.into_inner()
    }

    #[test]
    fn a_big_picture_is_made_to_fit_and_a_small_one_is_kept() {
        let small = png_of(&RgbaImage::from_pixel(40, 40, image::Rgba([9, 9, 9, 255])));
        assert_eq!(fit(&small).unwrap(), small);
        let mut seed = 1u32;
        let noisy = RgbaImage::from_fn(900, 900, |_, _| {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            image::Rgba([(seed >> 24) as u8, (seed >> 16) as u8, (seed >> 8) as u8, 255])
        });
        let out = fit(&png_of(&noisy)).unwrap();
        assert!(out.len() <= IMAGE_MAX);
        assert!(image::load_from_memory(&out).is_ok());
    }

    #[test]
    fn what_is_no_picture_is_refused() {
        assert!(fit(b"<svg></svg>").is_err());
    }
}
