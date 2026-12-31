//! Shared project pictures. The roster presentation is the authority for a blob read.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Cursor, Read};
use std::net::TcpStream;
use std::path::Path;
use std::time::Duration;

use base64::Engine;
use serde::{Deserialize, Deserializer};
use serde_json::json;

use crate::agent_management::{
    AgentManagementProvider, AgentManagementStore, ProjectIcon, ProjectIconPicture,
    ProjectIconPictureMode, ProjectId, deserialize_project_icon_patch, project_exists,
};
use crate::http::server::{SimpleHttpRequest, write_json_response};
use crate::management::user_profiles::{AvatarUpload, ImageRules, validate_image};
use crate::platform::lock_accounting::checked_operation;
use crate::session::model::is_session_avatar_picture_tag;

use super::archive_location::linked;
use super::session_avatars::{content_type, static_png, static_webp, tag};

pub const PATH: &str = "/v2/agent-management/project-icon-picture";
pub const DIR: &str = "project-icon-images";
pub const BODY_LIMIT: usize = 272 * 1024;
const LIMIT: usize = 64 * 1024;
const MAX_SIDE: u32 = 128;
const SCHEMA: &str = "cutex/human-management-project-icon-picture/v1";
const SWEEP_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UploadRequest {
    schema: String,
    project_id: ProjectId,
    expected_authority_epoch: u64,
    expected_presentation_revision: u64,
    #[serde(deserialize_with = "required_picture")]
    picture: Option<PictureUpload>,
    #[serde(default, deserialize_with = "deserialize_project_icon_patch")]
    icon: Option<Option<ProjectIcon>>,
}

fn required_picture<'de, D: Deserializer<'de>>(d: D) -> Result<Option<PictureUpload>, D::Error> {
    Option::deserialize(d)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PictureUpload {
    mode: ProjectIconPictureMode,
    image: ImageUpload,
    dark: Option<ImageUpload>,
    light: Option<ImageUpload>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImageUpload {
    content_type: String,
    data: String,
}

struct Image {
    version: String,
    bytes: Vec<u8>,
}

type InputError = (u16, &'static str, String);

fn invalid(message: impl Into<String>) -> InputError {
    (400, "invalid_project_icon_picture", message.into())
}

fn too_large(message: &str) -> InputError {
    (413, "project_icon_picture_too_large", message.into())
}

impl ImageUpload {
    fn decode(self) -> Result<Image, InputError> {
        if self.data.len() > LIMIT.div_ceil(3) * 4 {
            return Err(too_large("each project image may be at most 64 KiB"));
        }
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&self.data)
            .map_err(|_| invalid("the image data must be standard base64"))?;
        if bytes.len() > LIMIT {
            return Err(too_large("each project image may be at most 64 KiB"));
        }
        if !matches!(self.content_type.as_str(), "image/png" | "image/webp") {
            return Err(invalid("project pictures support PNG and WebP"));
        }
        let (image, bytes) = validate_image(
            &AvatarUpload {
                content_type: self.content_type,
                bytes,
            },
            ImageRules {
                max_bytes: LIMIT,
                min_side: 16,
                max_side: MAX_SIDE,
                square: true,
            },
        )
        .map_err(|error| invalid(error.message))?;
        if image.content_type == "image/png" {
            if !static_png(&bytes) {
                return Err(invalid("the PNG must contain one static image"));
            }
        } else {
            if !static_webp(&bytes, (image.width, image.height)) {
                return Err(invalid("the WebP must contain one complete static frame"));
            }
            let mut reader =
                image::ImageReader::with_format(Cursor::new(&bytes), image::ImageFormat::WebP);
            let mut limits = image::Limits::default();
            limits.max_image_width = Some(MAX_SIDE);
            limits.max_image_height = Some(MAX_SIDE);
            limits.max_alloc = Some(8 * 1024 * 1024);
            reader.limits(limits);
            let decoded = reader
                .decode()
                .map_err(|_| invalid("the WebP image could not be decoded"))?;
            if (decoded.width(), decoded.height()) != (image.width, image.height) {
                return Err(invalid("the WebP canvas and image dimensions differ"));
            }
        }
        Ok(Image {
            version: tag(&bytes),
            bytes,
        })
    }
}

impl PictureUpload {
    fn decode(self) -> Result<(ProjectIconPicture, Vec<Image>), InputError> {
        let image = self.image.decode()?;
        let dark = self.dark.map(ImageUpload::decode).transpose()?;
        let light = self.light.map(ImageUpload::decode).transpose()?;
        let picture = ProjectIconPicture {
            version: image.version.clone(),
            dark_version: dark.as_ref().map(|image| image.version.clone()),
            light_version: light.as_ref().map(|image| image.version.clone()),
            mode: self.mode,
        };
        Ok((
            picture,
            std::iter::once(image).chain(dark).chain(light).collect(),
        ))
    }
}

pub(super) fn query(path: &str) -> Option<(ProjectId, String)> {
    let (_, query) = path.split_once('?')?;
    let mut project = None;
    let mut version = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "project_id" if project.is_none() => {
                project = Some(ProjectId::new(value.into_owned()).ok()?)
            }
            "version" if version.is_none() && is_session_avatar_picture_tag(&value) => {
                version = Some(value.into_owned());
            }
            _ => return None,
        }
    }
    Some((project?, version?))
}

fn error(stream: &mut TcpStream, status: u16, code: &str, message: &str) -> anyhow::Result<()> {
    let reason = match status {
        405 => "Method Not Allowed",
        413 => "Payload Too Large",
        _ => super::server::http_reason_for(status),
    };
    super::server::write_v2_error(
        stream,
        status,
        reason,
        code,
        message,
        status == 503,
        json!({}),
    )
}

fn unavailable(stream: &mut TcpStream, cause: anyhow::Error) -> anyhow::Result<()> {
    eprintln!("project icon picture unavailable: {cause:#}");
    error(
        stream,
        503,
        "project_icon_picture_unavailable",
        "project icon picture storage is unavailable",
    )
}

pub(super) fn handle(stream: &mut TcpStream, request: &SimpleHttpRequest) -> anyhow::Result<()> {
    match request.method.as_str() {
        "GET" => {
            let Some((project, version)) = query(&request.path) else {
                return error(
                    stream,
                    400,
                    "invalid_project_icon_picture",
                    "project_id and version are required",
                );
            };
            match load(&project, &version) {
                Ok(Some((mime, bytes))) => super::users_api::write_versioned_image(
                    stream, request, &version, mime, &bytes, true,
                ),
                Ok(None) => error(
                    stream,
                    404,
                    "project_icon_picture_not_found",
                    "project icon picture not found",
                ),
                Err(cause) => unavailable(stream, cause),
            }
        }
        "POST" => upload(stream, &request.body),
        _ => error(stream, 405, "invalid_method", "GET or POST required"),
    }
}

fn upload(stream: &mut TcpStream, body: &[u8]) -> anyhow::Result<()> {
    if body.len() > BODY_LIMIT {
        let (status, code, message) =
            too_large("the project picture request may be at most 272 KiB");
        return error(stream, status, code, &message);
    }
    let Ok(input) = serde_json::from_slice::<UploadRequest>(body) else {
        return error(
            stream,
            400,
            "invalid_project_icon_picture",
            "invalid project picture request",
        );
    };
    if input.schema != SCHEMA
        || input.expected_authority_epoch > crate::role_revision::MAX_JSON_SAFE_INTEGER
        || input.expected_presentation_revision > crate::role_revision::MAX_JSON_SAFE_INTEGER
        || input.picture.is_some() && input.icon.is_some()
    {
        return error(
            stream,
            400,
            "invalid_project_icon_picture",
            "invalid schema, revision or fallback icon patch",
        );
    }
    let decoded = match input.picture.map(PictureUpload::decode).transpose() {
        Ok(decoded) => decoded,
        Err((status, code, message)) => return error(stream, status, code, &message),
    };
    let provider = match AgentManagementProvider::open_default() {
        Ok(provider) => provider,
        Err(cause) => return unavailable(stream, cause),
    };
    let picture = decoded.as_ref().map(|(picture, _)| picture);
    // Hold the file fence until the roster reference commits. A failed CAS can
    // leave an unreferenced blob for the sweeper, never a dangling reference.
    let revision = {
        let _files = match decoded
            .as_ref()
            .map(|(_, images)| publish(images))
            .transpose()
        {
            Ok(files) => files,
            Err(cause) => return unavailable(stream, cause),
        };
        provider.update_project_icon_picture(
            &input.project_id,
            input.expected_authority_epoch,
            input.expected_presentation_revision,
            picture,
            input.icon,
        )
    };
    match revision {
        Ok(revision) => write_json_response(
            stream,
            200,
            "OK",
            &json!({
                "project_id": input.project_id,
                "presentation_revision": revision,
                "icon_picture": picture,
            }),
        ),
        Err(cause) => super::server::write_agent_management_control_error(stream, cause),
    }
}

/// New picture references, reads and sweeping take this fence in that order
/// relative to the roster. Other roster writers can only retain or clear refs.
fn lock_directory(dir: &Path, create: bool) -> anyhow::Result<Option<File>> {
    match fs::symlink_metadata(dir) {
        Ok(metadata) => anyhow::ensure!(
            metadata.is_dir() && !linked(&metadata),
            "unsafe picture directory"
        ),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if !create {
                return Ok(None);
            }
            crate::management::client_tokens::ensure_private_dir(dir)?;
        }
        Err(error) => return Err(error.into()),
    }
    let path = dir.join(".sweep.lock");
    match fs::symlink_metadata(&path) {
        Ok(metadata) => anyhow::ensure!(
            metadata.is_file() && !linked(&metadata),
            "unsafe picture lock"
        ),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    fs2::FileExt::lock_exclusive(&file)?;
    Ok(Some(file))
}

fn read_blob(path: &Path, version: &str) -> anyhow::Result<Option<Vec<u8>>> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        metadata.is_file() && !linked(&metadata),
        "unsafe picture blob"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take(LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    Ok((bytes.len() <= LIMIT && tag(&bytes) == version).then_some(bytes))
}

fn publish(images: &[Image]) -> anyhow::Result<File> {
    let dir = crate::config::paths::config_dir()?.join(DIR);
    let lock = lock_directory(&dir, true)?.expect("picture directory was created");
    for image in images {
        let path = dir.join(&image.version);
        if read_blob(&path, &image.version)?.is_none() {
            crate::config::atomic::write_private_bytes_atomic(&path, &image.bytes)?;
        }
    }
    Ok(lock)
}

fn load(project: &ProjectId, version: &str) -> anyhow::Result<Option<(&'static str, Vec<u8>)>> {
    let dir = crate::config::paths::config_dir()?.join(DIR);
    let Some(_lock) = lock_directory(&dir, false)? else {
        return Ok(None);
    };
    let snapshot = AgentManagementStore::open_default()?.directory_snapshot_shared()?;
    let picture = snapshot
        .project_presentations
        .get(project)
        .and_then(|settings| settings.icon_picture());
    if !project_exists(&snapshot, project)
        || !picture.is_some_and(|picture| picture.versions().any(|key| key == version))
    {
        return Ok(None);
    }
    Ok(read_blob(&dir.join(version), version)?.and_then(|bytes| {
        let mime = content_type(&bytes)?;
        matches!(mime, "image/png" | "image/webp").then_some((mime, bytes))
    }))
}

pub(crate) fn start_sweeper() -> anyhow::Result<()> {
    let dir = crate::config::paths::config_dir()?.join(DIR);
    std::thread::Builder::new()
        .name("project-icon-sweep".into())
        .spawn(move || {
            loop {
                if let Err(error) = sweep(&dir) {
                    eprintln!("project icon picture cleanup incomplete: {error:#}");
                }
                checked_operation!(RetrySleep, std::thread::sleep(SWEEP_INTERVAL));
            }
        })?;
    Ok(())
}

pub(super) fn sweep(dir: &Path) -> anyhow::Result<()> {
    let Some(_lock) = lock_directory(dir, false)? else {
        return Ok(());
    };
    let snapshot = AgentManagementStore::open_default()?.directory_snapshot_shared()?;
    let mut referenced = HashSet::new();
    for presentation in snapshot.project_presentations.values() {
        if let Some(picture) = presentation.icon_picture() {
            referenced.extend(picture.versions().map(str::to_owned));
        }
    }
    for entry in checked_operation!(DirectoryScan, fs::read_dir(dir))? {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|key| is_session_avatar_picture_tag(key) && !referenced.contains(key))
            && entry.file_type()?.is_file()
        {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}
