//! Validation of version 1 declarative packs. Nothing is extracted to disk.
use std::collections::BTreeMap;

use semver::Version;
use serde::Deserialize;
use serde_json::Value;

use super::archive;

pub(crate) const MAX_PACK_BYTES: usize = 4 * 1024 * 1024;
const MAX_FRAMES: u32 = 120;
const PNG: &[u8] = b"\x89PNG\r\n\x1a\n";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Invalid(pub(crate) &'static str);
pub(crate) type Result<T> = std::result::Result<T, Invalid>;

pub(super) struct Validated {
    pub id: String,
    pub version: Version,
    pub name: Value,
    pub animated: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Manifest {
    id: String,
    name: Value,
    version: String,
    author: Option<String>,
    preview: Option<String>,
    density: u32,
    side: Option<Side>,
    mirror: Option<Mirror>,
    light: Value,
    dark: Option<Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Side {
    Left,
    Right,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mirror {
    Flip,
    None,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Variant {
    body: Body,
    padding: Insets<f64>,
    safe: Option<Insets<f64>>,
    outset: Option<Insets<f64>>,
    align: Option<Align>,
    text: Text,
    surface: Option<String>,
    outline_radius: Option<u32>,
    anim: Option<Animation>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Align {
    Start,
    Center,
}

#[derive(Deserialize)]
struct Body {
    image: String,
    nine: Insets<u32>,
}

#[derive(Deserialize)]
struct Insets<T> {
    top: T,
    right: T,
    bottom: T,
    left: T,
}

impl<T: Copy> Insets<T> {
    fn values(&self) -> [T; 4] {
        [self.top, self.right, self.bottom, self.left]
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Text {
    color: String,
    link: Option<String>,
    code_bg: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Animation {
    frames: Frames,
    frame_ms: u32,
    loops: u32,
    cover: u32,
    layer: Option<Layer>,
}

#[derive(Deserialize)]
struct Frames {
    dir: String,
    count: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Layer {
    Over,
    Under,
}

pub(super) fn valid_id(id: &str) -> bool {
    let mut chars = id.bytes();
    id.len() <= 64
        && chars.next().is_some_and(id_character)
        && chars.all(|c| id_character(c) || matches!(c, b'.' | b'-'))
}

fn id_character(c: u8) -> bool {
    c.is_ascii_lowercase() || c.is_ascii_digit()
}

fn fail(code: &'static str) -> Invalid {
    Invalid(code)
}

pub(super) fn validate(bytes: &[u8]) -> Result<Validated> {
    validate_files(&archive::read(bytes)?)
}

pub(super) fn validate_files(files: &BTreeMap<String, Vec<u8>>) -> Result<Validated> {
    let manifest = files
        .get("bubble.json")
        .ok_or_else(|| fail("missing_file"))?;
    let raw: Value = serde_json::from_slice(manifest).map_err(|_| fail("bad_json"))?;
    let root = raw.as_object().ok_or_else(|| fail("bad_json"))?;
    if raw["format"] != "cutex-bubble" {
        return Err(fail("bad_format"));
    }
    match raw["formatVersion"].as_u64() {
        Some(1) => {}
        Some(v) if v > 1 => return Err(fail("format_too_new")),
        _ => return Err(fail("bad_field")),
    }
    if declares_url(&raw) {
        return Err(fail("remote_url"));
    }
    if ["id", "name", "version", "density", "light"]
        .iter()
        .any(|key| !root.contains_key(*key))
    {
        return Err(fail("missing_field"));
    }
    let Manifest {
        id,
        name,
        version,
        author,
        preview,
        density,
        side: _side,
        mirror: _mirror,
        light,
        dark,
    } = serde_json::from_value(raw).map_err(|_| fail("bad_field"))?;
    let version = Version::parse(&version).map_err(|_| fail("bad_field"))?;
    if !valid_id(&id)
        || version.to_string().len() > 128
        || !valid_name(&name)
        || author
            .as_deref()
            .is_some_and(|text| text.encode_utf16().count() > 120)
        || !(1..=4).contains(&density)
    {
        return Err(fail("bad_field"));
    }
    for (path, bytes) in files
        .iter()
        .filter(|(path, _)| path.as_str() != "bubble.json")
    {
        if path.ends_with(".txt") && std::str::from_utf8(bytes).is_ok() && !looks_svg(bytes) {
            continue;
        }
        still_image(path, bytes)?;
    }
    if let Some(preview) = preview {
        let (width, height) = image(files, &preview)?;
        if width > 256 || height > 256 {
            return Err(fail("too_big"));
        }
    }
    let mut animated = validate_variant(light.clone(), density, files)?;
    if let Some(mut dark) = dark {
        if !dark.is_object() {
            return Err(fail("bad_field"));
        }
        inherit(&light, &mut dark);
        animated |= validate_variant(dark, density, files)?;
    }
    if files.len() > 300 {
        return Err(fail("too_many_files"));
    }
    Ok(Validated {
        id,
        version,
        name,
        animated,
    })
}

fn valid_text(text: &str) -> bool {
    !text.trim().is_empty() && text.encode_utf16().count() <= 80
}

fn declares_url(value: &Value) -> bool {
    match value {
        Value::String(text) => {
            let text = text.to_ascii_lowercase();
            text.contains("://")
                || text
                    .split(|c: char| c.is_whitespace() || matches!(c, '(' | '"' | '\''))
                    .any(|part| {
                        [
                            "//",
                            "data:",
                            "javascript:",
                            "blob:",
                            "file:",
                            "content:",
                            "cid:",
                            "filesystem:",
                        ]
                        .iter()
                        .any(|prefix| part.starts_with(prefix))
                    })
        }
        Value::Array(values) => values.iter().any(declares_url),
        Value::Object(fields) => fields.values().any(declares_url),
        _ => false,
    }
}

fn valid_name(value: &Value) -> bool {
    value.as_str().is_some_and(valid_text)
        || value.as_object().is_some_and(|names| {
            !names.is_empty()
                && names
                    .values()
                    .all(|name| name.as_str().is_some_and(valid_text))
        })
}

fn inherit(light: &Value, dark: &mut Value) {
    if let (Some(light), Some(dark)) = (light.as_object(), dark.as_object_mut()) {
        for (key, value) in light {
            match dark.get_mut(key) {
                Some(_) => {}
                None => {
                    dark.insert(key.clone(), value.clone());
                }
            }
        }
    }
}

fn color(value: &str) -> bool {
    matches!(value.len(), 7 | 9)
        && value.starts_with('#')
        && value.as_bytes()[1..].iter().all(u8::is_ascii_hexdigit)
}

fn asset_path(path: &str, max_len: usize) -> Result<()> {
    if path.contains("://") || path.starts_with("//") || path.starts_with("data:") {
        return Err(fail("remote_url"));
    }
    if !archive::safe_path(path)
        || path.len() > max_len
        || !path
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-' | b'/'))
    {
        return Err(fail("bad_path"));
    }
    Ok(())
}

fn image(files: &BTreeMap<String, Vec<u8>>, path: &str) -> Result<(u32, u32)> {
    asset_path(path, 160)?;
    still_image(path, files.get(path).ok_or_else(|| fail("missing_file"))?)
}

fn validate_variant(value: Value, density: u32, files: &BTreeMap<String, Vec<u8>>) -> Result<bool> {
    let fields = value.as_object().ok_or_else(|| fail("bad_field"))?;
    if ["body", "padding", "text"]
        .iter()
        .any(|key| !fields.contains_key(*key))
        || value["text"]
            .as_object()
            .is_some_and(|text| !text.contains_key("color"))
    {
        return Err(fail("missing_field"));
    }
    let Variant {
        body,
        padding,
        safe,
        outset,
        align: _align,
        text,
        surface,
        outline_radius,
        anim,
    } = serde_json::from_value(value).map_err(|_| fail("bad_field"))?;
    let (width, height) = image(files, &body.image)?;
    if width % density != 0 || height % density != 0 {
        return Err(fail("size_not_density_multiple"));
    }
    if body.nine.top.saturating_add(body.nine.bottom) >= height
        || body.nine.left.saturating_add(body.nine.right) >= width
    {
        return Err(fail("nine_too_big"));
    }
    if body.nine.values().into_iter().any(|n| n % density != 0) {
        return Err(fail("nine_not_density_multiple"));
    }
    if [Some(padding), safe, outset]
        .iter()
        .flatten()
        .flat_map(Insets::values)
        .any(|n| !(0.0..=64.0).contains(&n))
        || outline_radius.is_some_and(|radius| radius > 64)
        || surface.as_deref().is_some_and(|value| !color(value))
        || !color(&text.color)
        || text.link.as_deref().is_some_and(|c| !color(c))
        || text.code_bg.as_deref().is_some_and(|c| !color(c))
    {
        return Err(fail("bad_field"));
    }
    let Some(Animation {
        frames,
        frame_ms,
        loops,
        cover,
        layer: _layer,
    }) = anim
    else {
        return Ok(false);
    };
    if frames.count > MAX_FRAMES {
        return Err(fail("too_many_frames"));
    }
    if frames.count == 0
        || loops > 1_000_000
        || !(40..=1000).contains(&frame_ms)
        || !(1..=frames.count).contains(&cover)
    {
        return Err(fail("bad_field"));
    }
    asset_path(&frames.dir, 120)?;
    for index in 1..=frames.count {
        let png = format!("{}/{index:04}.png", frames.dir);
        let webp = format!("{}/{index:04}.webp", frames.dir);
        let size = image(
            files,
            if files.contains_key(&png) {
                &png
            } else {
                &webp
            },
        )?;
        if size != (width, height) {
            return Err(fail("frame_size_mismatch"));
        }
    }
    Ok(true)
}

fn looks_svg(bytes: &[u8]) -> bool {
    std::str::from_utf8(bytes).is_ok_and(|text| {
        text.trim_start().starts_with("<svg")
            || (text.trim_start().starts_with("<?xml") && text.contains("<svg"))
    })
}

fn still_image(path: &str, bytes: &[u8]) -> Result<(u32, u32)> {
    if bytes.len() > 512 * 1024 {
        return Err(fail("too_big"));
    }
    let png = bytes.starts_with(PNG);
    if !png && !(bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP")) {
        let refused = bytes.starts_with(b"\xff\xd8")
            || bytes.starts_with(b"GIF87a")
            || bytes.starts_with(b"GIF89a")
            || looks_svg(bytes);
        return Err(fail(if refused {
            "refused_type"
        } else {
            "unknown_type"
        }));
    }
    let extension = path
        .rsplit_once('.')
        .map(|(_, ext)| ext)
        .unwrap_or_default();
    if !extension.eq_ignore_ascii_case(if png { "png" } else { "webp" }) {
        return Err(fail("unknown_type"));
    }
    let invalid = || fail("unknown_type");
    let mut chunks = bytes
        .get(if png { 8.. } else { 12.. })
        .ok_or_else(invalid)?;
    let mut png_ended = false;
    while !chunks.is_empty() {
        let head = chunks.get(..8).ok_or_else(invalid)?;
        let field = if png { &head[..4] } else { &head[4..] }
            .try_into()
            .map_err(|_| invalid())?;
        let len = if png {
            u32::from_be_bytes(field)
        } else {
            u32::from_le_bytes(field)
        } as usize;
        let chunk = if png { &head[4..] } else { &head[..4] };
        let extra = if png { 4 } else { len % 2 };
        let end = 8usize
            .checked_add(len)
            .and_then(|n| n.checked_add(extra))
            .ok_or_else(invalid)?;
        if png && matches!(chunk, b"acTL" | b"fcTL" | b"fdAT") {
            return Err(fail("animated_png"));
        }
        if !png
            && (matches!(chunk, b"ANIM" | b"ANMF")
                || (chunk == b"VP8X" && chunks.get(8).is_some_and(|flags| flags & 2 != 0)))
        {
            return Err(fail("animated_webp"));
        }
        chunks = chunks.get(end..).ok_or_else(invalid)?;
        if png && chunk == b"IEND" {
            if len != 0 || !chunks.is_empty() {
                return Err(invalid());
            }
            png_ended = true;
        }
    }
    if png && !png_ended {
        return Err(invalid());
    }
    let size = crate::management::v2::image_dimensions::dimensions(bytes).ok_or_else(invalid)?;
    if size.0 > 1024 || size.1 > 1024 {
        return Err(fail("too_big"));
    }
    Ok(size)
}
