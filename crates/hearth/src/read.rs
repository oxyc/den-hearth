//! Provider-neutral projection of configured Stremio read resources (`den-spec` read-resources-v1).

use std::collections::HashSet;

use async_trait::async_trait;
use blake2::{Blake2s256, Digest};
use bytes::Bytes;
use http_body_util::{BodyExt, Limited};
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::application::{json as response_json, Hearth};
use crate::den::ReadAddon;
use crate::playback::neutral::{self, AddonContent};
use crate::Body;

const MAX_BODY: usize = 128 << 10;
const MIN_LIBRARY_WIRE: i64 = 6;
const CONTRACT: i64 = 1;

#[derive(Clone, Copy)]
struct Dispatch<'a> {
    playback: &'a crate::playback::Playback,
    scout: Option<&'a crate::scout::Scout>,
    enabled: bool,
    owner: &'a str,
    config: &'a str,
    scope: &'a str,
    origin: &'static str,
    youtube: bool,
}

/// Profile state resolved and authenticated by the trusted Edge ingress. This is intentionally a request extension,
/// not another client-controlled read-resource header or operation member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProjectionContext {
    pub(crate) interface_locale: String,
    pub(crate) profile_id: String,
    pub(crate) role: Option<String>,
    pub(crate) content_policy: ContentPolicy,
    pub(crate) kid_approvals: HashSet<ApprovedContent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ContentPolicy {
    pub(crate) maximum_age: Option<u8>,
    pub(crate) unknown_ratings: String,
    pub(crate) revision: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct ApprovedContent {
    pub(crate) authority: String,
    pub(crate) kind: String,
    pub(crate) id: String,
}

/// The projection facts in Edge's authenticated overlay envelope. This type is deliberately distinct from
/// `ProjectionContext`: deserializing an outer RPC does not grant authority until the overlay has authenticated
/// Edge and calls `ProjectionContext::from_trusted`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ProjectionInput {
    interface_locale: String,
    profile_id: String,
    #[serde(default)]
    role: Option<String>,
    content_policy: ContentPolicyInput,
    #[serde(default)]
    kid_approvals: Vec<ApprovalInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ContentPolicyInput {
    maximum_age: Value,
    unknown_ratings: String,
    revision: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApprovalInput {
    namespace: String,
    #[serde(rename = "type")]
    kind: String,
    id: String,
}

impl ProjectionContext {
    pub(crate) fn from_trusted(input: ProjectionInput) -> Option<Self> {
        let maximum_age = match input.content_policy.maximum_age {
            Value::Null => None,
            Value::Number(value) => Some(u8::try_from(value.as_u64()?).ok()?),
            _ => return None,
        };
        let context = Self {
            interface_locale: input.interface_locale,
            profile_id: input.profile_id,
            role: input.role,
            content_policy: ContentPolicy {
                maximum_age,
                unknown_ratings: input.content_policy.unknown_ratings,
                revision: input.content_policy.revision,
            },
            kid_approvals: input
                .kid_approvals
                .into_iter()
                .map(|approval| ApprovedContent {
                    authority: approval.namespace,
                    kind: approval.kind,
                    id: approval.id,
                })
                .collect(),
        };
        context.valid().then_some(context)
    }

    fn valid(&self) -> bool {
        valid_locale(&self.interface_locale)
            && !self.profile_id.is_empty()
            && self.profile_id.len() <= 128
            && self.profile_id.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
            && self.role.as_deref().is_none_or(|role| matches!(role, "owner" | "kid" | "adult" | "visitor"))
            && self.content_policy.maximum_age.is_none_or(|age| age <= 18)
            && matches!(self.content_policy.unknown_ratings.as_str(), "allow" | "block")
            && !self.content_policy.revision.is_empty()
            && self.content_policy.revision.len() <= 128
            && self.kid_approvals.iter().all(|approval| {
                (approval.authority == "tmdb"
                    || approval.authority.strip_prefix("addon:").is_some_and(|authority| {
                        authority.len() == 32
                            && authority
                                .bytes()
                                .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
                    }))
                    && !approval.kind.is_empty()
                    && approval.kind.len() <= 128
                    && !approval.id.is_empty()
                    && approval.id.len() <= 4096
            })
    }

    fn allows(&self, addon: &ReadAddon, item: &Value) -> bool {
        let explicit_approval = item
            .get("type")
            .and_then(Value::as_str)
            .zip(item.get("id").and_then(Value::as_str))
            .is_some_and(|(kind, id)| self.approves(addon, kind, id));
        self.allows_with_approval(item, explicit_approval)
    }

    fn allows_with_approval(&self, item: &Value, explicit_approval: bool) -> bool {
        let request = json!({
            "op":"profile_policy_allows",
            "policy":{"maximumAge":self.content_policy.maximum_age,"unknownRatings":self.content_policy.unknown_ratings},
            "minimumAge":item.get("minimumAge").cloned().unwrap_or(Value::Null),
            "explicitApproval":explicit_approval
        });
        serde_json::from_str::<Value>(&den_sync::evaluate(&request.to_string()))
            .ok()
            .and_then(|answer| answer.get("ok").and_then(Value::as_bool))
            .unwrap_or(false)
    }

    fn approves(&self, addon: &ReadAddon, kind: &str, id: &str) -> bool {
        self.kid_approvals.contains(&ApprovedContent {
            authority: addon.authority.clone(),
            kind: kind.to_owned(),
            id: id.to_owned(),
        })
    }
}

#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestReader(std::sync::Arc<dyn Reader>);

#[derive(Clone)]
pub(crate) struct PlaybackScope(pub(crate) String);

/// The provider-neutral facts jobs persists for one resolved video. Any source locator stays private and is
/// reduced to Scout's opaque managed content reference before it crosses this module boundary.
pub(crate) struct JobVideo {
    pub(crate) video: Value,
    pub(crate) presentation: Value,
    pub(crate) content_ref: Option<String>,
}

/// Metadata and the authoritative ordered catalog learned while resolving a jobs target.
pub(crate) struct JobTarget {
    pub(crate) presentation: Value,
    pub(crate) videos: Vec<JobVideo>,
    pub(crate) revision: String,
}

pub(crate) fn capabilities(method: &Method, headers: &hyper::HeaderMap) -> Response<Body> {
    if *method == Method::OPTIONS {
        return stamped(preflight());
    }
    if !matches!(*method, Method::GET | Method::HEAD) {
        return stamped(den_http::json(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({"error":"method_not_allowed"}),
            &[("allow", "GET, HEAD"), ("cache-control", "no-store")],
        ));
    }
    stamped(gate(headers))
}

pub(crate) async fn handle<B>(
    hearth: &Hearth,
    config: &str,
    operation: &str,
    req: Request<B>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    #[cfg(test)]
    if let Some(reader) = req.extensions().get::<TestReader>().cloned() {
        return stamped(handle_with(reader.0.as_ref(), hearth, config, operation, req).await);
    }
    stamped(handle_with(&Network, hearth, config, operation, req).await)
}

async fn handle_with<B>(
    reader: &dyn Reader,
    hearth: &Hearth,
    config: &str,
    operation: &str,
    req: Request<B>,
) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if req.method() == Method::OPTIONS {
        return preflight();
    }
    if operation == "capabilities" && matches!(*req.method(), Method::GET | Method::HEAD) {
        return gate(req.headers());
    }
    if req.method() != Method::POST {
        return den_http::json(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({"error":"method_not_allowed"}),
            &[("allow", "POST, OPTIONS"), ("cache-control", "no-store")],
        );
    }
    let gated = gate(req.headers());
    if !gated.status().is_success() {
        return gated;
    }
    let context = match projection_context(&req) {
        Ok(context) => context,
        Err(error) => return *error,
    };
    let dispatch_scope = req
        .extensions()
        .get::<PlaybackScope>()
        .map(|scope| scope.0.clone())
        .unwrap_or_else(|| config.to_owned());
    let dispatch_owner = neutral::request_owner(req.headers(), &dispatch_scope);
    let install = match hearth.den.open(config) {
        Ok(install) => install,
        Err(_) => return response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_config"})),
    };
    let body = match Limited::new(req.into_body(), MAX_BODY).collect().await {
        Ok(body) => body.to_bytes(),
        Err(_) => return response_json(StatusCode::PAYLOAD_TOO_LARGE, &json!({"error":"body_too_large"})),
    };
    let request: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return bad_request(),
    };
    if operation == "addons" {
        let mut addons = Vec::new();
        for addon in &install.addons {
            let Some(manifest) = reader.get(addon, &["manifest.json"], &[]).await else {
                continue;
            };
            addons.push(project_manifest(addon, &manifest, &context));
        }
        let managed = install.members.contains(&"scout") && hearth.scout.is_some();
        let youtube = neutral::youtube_available(hearth);
        return response_json(
            StatusCode::OK,
            &json!({"addons":addons,"compatibility":compatibility(hearth.playback.enabled(),managed,youtube)}),
        );
    }
    let Some(authority) = request.get("authority").and_then(Value::as_str) else {
        return bad_request();
    };
    let Some(addon) = install.addons.iter().find(|addon| addon.authority == authority) else {
        return response_json(StatusCode::NOT_FOUND, &json!({"error":"addon_not_found"}));
    };
    let Some(manifest) = reader.get(addon, &["manifest.json"], &[]).await else {
        return response_json(StatusCode::BAD_GATEWAY, &json!({"error":"addon_unavailable"}));
    };
    let answer = match operation {
        "catalog" => catalog(reader, addon, &manifest, &request, &context).await,
        "metadata" => {
            item_resource(
                reader,
                addon,
                &manifest,
                &request,
                "meta",
                &context,
                Some(Dispatch {
                    playback: &hearth.playback,
                    scout: hearth.scout.as_ref(),
                    enabled: hearth.playback.enabled(),
                    owner: &dispatch_owner,
                    config,
                    scope: &dispatch_scope,
                    origin: "metadata",
                    youtube: neutral::youtube_available(hearth),
                }),
            )
            .await
        }
        "sources" => {
            item_resource(
                reader,
                addon,
                &manifest,
                &request,
                "stream",
                &context,
                Some(Dispatch {
                    playback: &hearth.playback,
                    scout: hearth.scout.as_ref(),
                    enabled: hearth.playback.enabled(),
                    owner: &dispatch_owner,
                    config,
                    scope: &dispatch_scope,
                    origin: "stream",
                    youtube: neutral::youtube_available(hearth),
                }),
            )
            .await
        }
        "subtitles" => item_resource(reader, addon, &manifest, &request, "subtitles", &context, None).await,
        _ => return response_json(StatusCode::NOT_FOUND, &json!({"error":"not_found"})),
    };
    match answer {
        Ok(value) => response_json(StatusCode::OK, &value),
        Err((status, error)) => response_json(status, &json!({"error":error})),
    }
}

fn stamped(mut response: Response<Body>) -> Response<Body> {
    den_http::cors_stamp(response.headers_mut(), "Content-Type, Retry-After");
    response
}

fn preflight() -> Response<Body> {
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .header("access-control-allow-methods", "GET, HEAD, POST, OPTIONS")
        .header(
            "access-control-allow-headers",
            "content-type, x-den-read-resources, x-den-client, x-den-client-version, x-den-library-wire, x-den-interface-locale",
        )
        .header("access-control-max-age", "86400")
        .header("cache-control", "public, max-age=86400")
        .body(den_http::full(""))
        .expect("static read-resource preflight")
}

fn gate(headers: &hyper::HeaderMap) -> Response<Body> {
    let product = header(headers, "x-den-client").unwrap_or("");
    let minimum = match product {
        "apple-tv" | "apple-mobile" => 1534,
        "web" => 411,
        _ => 0,
    };
    let body = json!({
        "v":1,"readResources":1,"minimumClientVersion":minimum,"minimumLibraryWire":MIN_LIBRARY_WIRE
    });
    let accepted = minimum > 0
        && integer_header(headers, "x-den-client-version").is_some_and(|value| value >= minimum)
        && integer_header(headers, "x-den-read-resources") == Some(CONTRACT)
        && integer_header(headers, "x-den-library-wire").is_some_and(|value| value >= MIN_LIBRARY_WIRE);
    if accepted {
        response_json(StatusCode::OK, &body)
    } else {
        let mut body = body;
        body["error"] = json!("update_required");
        response_json(StatusCode::UPGRADE_REQUIRED, &body)
    }
}

fn header<'a>(headers: &'a hyper::HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name)?.to_str().ok()
}

fn integer_header(headers: &hyper::HeaderMap, name: &str) -> Option<i64> {
    header(headers, name)?.parse::<i64>().ok().filter(|value| *value >= 0)
}

fn projection_context<B>(req: &Request<B>) -> Result<ProjectionContext, Box<Response<Body>>> {
    let Some(context) = req.extensions().get::<ProjectionContext>() else {
        return Err(Box::new(response_json(
            StatusCode::BAD_REQUEST,
            &json!({"error":"projection_context_required"}),
        )));
    };
    if !context.valid()
        || header(req.headers(), "x-den-interface-locale") != Some(context.interface_locale.as_str())
    {
        return Err(Box::new(response_json(
            StatusCode::BAD_REQUEST,
            &json!({"error":"bad_projection_context"}),
        )));
    }
    Ok(context.clone())
}

fn valid_locale(locale: &str) -> bool {
    (2..=35).contains(&locale.len())
        && !locale.starts_with('-')
        && !locale.ends_with('-')
        && locale.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

async fn catalog(
    reader: &dyn Reader,
    addon: &ReadAddon,
    manifest: &Value,
    request: &Value,
    context: &ProjectionContext,
) -> Result<Value, (StatusCode, &'static str)> {
    let ty = string(request, "type")?;
    let catalog_id = string(request, "catalogId")?;
    let arguments = arguments(request)?;
    let catalog = manifest["catalogs"]
        .as_array()
        .and_then(|catalogs| {
            catalogs.iter().find(|catalog| catalog["type"] == ty && catalog["id"] == catalog_id)
        })
        .ok_or((StatusCode::NOT_FOUND, "catalog_not_found"))?;
    let extras = catalog.get("extra").and_then(Value::as_array).cloned().unwrap_or_default();
    validate_arguments(&arguments, &extras)?;
    resource_allowed(manifest, "catalog", ty, None)?;
    let encoded = encode_arguments(&arguments, &extras);
    let answer = reader
        .get(addon, &["catalog", ty, catalog_id], &encoded)
        .await
        .ok_or((StatusCode::BAD_GATEWAY, "addon_unavailable"))?;
    Ok(project_catalog(addon, &answer, context))
}

fn project_catalog(addon: &ReadAddon, answer: &Value, context: &ProjectionContext) -> Value {
    let items = answer["metas"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|meta| context.allows(addon, meta))
        .filter_map(|meta| project_meta(addon, meta, false, context, None, None))
        .collect::<Vec<_>>();
    json!({"items":items})
}

async fn item_resource(
    reader: &dyn Reader,
    addon: &ReadAddon,
    manifest: &Value,
    request: &Value,
    resource: &str,
    context: &ProjectionContext,
    dispatch: Option<Dispatch<'_>>,
) -> Result<Value, (StatusCode, &'static str)> {
    validate_identity(request, addon)?;
    let locator =
        request.get("locator").and_then(Value::as_object).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    if locator.get("addon").and_then(Value::as_str) != Some(addon.authority.as_str()) {
        return Err((StatusCode::BAD_REQUEST, "bad_request"));
    }
    let ty = locator.get("type").and_then(Value::as_str).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    let id = locator.get("id").and_then(Value::as_str).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    let arguments = arguments(request)?;
    resource_allowed(manifest, resource, ty, Some(id))?;
    if resource != "meta" {
        require_content_eligibility(reader, addon, manifest, request, context).await?;
    }
    let answer = reader
        .get(addon, &[resource, ty, id], &encode_arguments(&arguments, &[]))
        .await
        .ok_or((StatusCode::BAD_GATEWAY, "addon_unavailable"))?;
    match resource {
        "meta"
            if !context.allows_with_approval(&answer["meta"], request_approved(context, addon, request)) =>
        {
            Err((StatusCode::NOT_FOUND, "content_not_available"))
        }
        "meta" => answer["meta"]
            .as_object()
            .and_then(|_| project_meta(addon, &answer["meta"], true, context, dispatch, Some(request)))
            .ok_or((StatusCode::BAD_GATEWAY, "bad_addon_response")),
        "stream" => Ok(project_streams(addon, request, &answer, context, dispatch)),
        _ => Ok(project_subtitles(&answer, context)),
    }
}

/// Source and subtitle responses do not carry title maturity. Establish it from the addon's metadata before any
/// locator, subtitle URL or external-open action leaves Hearth. A fully unrestricted policy needs no fact, and an
/// exact Kid title approval is itself the profiles-v1 override; every other context fails closed if metadata cannot
/// establish eligibility.
async fn require_content_eligibility(
    reader: &dyn Reader,
    addon: &ReadAddon,
    manifest: &Value,
    request: &Value,
    context: &ProjectionContext,
) -> Result<(), (StatusCode, &'static str)> {
    let content =
        request.get("content").and_then(Value::as_object).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    let kind = content.get("type").and_then(Value::as_str).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    let id = content.get("id").and_then(Value::as_str).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    if context.approves(addon, kind, id) {
        return Ok(());
    }
    let unrestricted =
        context.content_policy.maximum_age.is_none() && context.content_policy.unknown_ratings == "allow";
    if resource_allowed(manifest, "meta", kind, Some(id)).is_err() {
        return if unrestricted { Ok(()) } else { Err((StatusCode::NOT_FOUND, "content_not_available")) };
    }
    let Some(answer) = reader.get(addon, &["meta", kind, id], &[]).await else {
        return if unrestricted { Ok(()) } else { Err((StatusCode::NOT_FOUND, "content_not_available")) };
    };
    let Some(meta) = answer.get("meta").filter(|meta| meta.is_object()) else {
        return Err((StatusCode::BAD_GATEWAY, "bad_addon_response"));
    };
    if context.allows_with_approval(meta, false) {
        Ok(())
    } else {
        Err((StatusCode::NOT_FOUND, "content_not_available"))
    }
}

fn request_approved(context: &ProjectionContext, addon: &ReadAddon, request: &Value) -> bool {
    request["content"]
        .get("type")
        .and_then(Value::as_str)
        .zip(request["content"].get("id").and_then(Value::as_str))
        .is_some_and(|(kind, id)| context.approves(addon, kind, id))
}

fn validate_identity(request: &Value, addon: &ReadAddon) -> Result<(), (StatusCode, &'static str)> {
    let content =
        request.get("content").and_then(Value::as_object).ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    if content.get("namespace").and_then(Value::as_str) != Some(addon.authority.as_str())
        || content.get("type").and_then(Value::as_str).is_none()
        || content.get("id").and_then(Value::as_str).is_none()
    {
        return Err((StatusCode::BAD_REQUEST, "bad_request"));
    }
    Ok(())
}

pub(crate) fn resource_allowed(
    manifest: &Value,
    name: &str,
    ty: &str,
    id: Option<&str>,
) -> Result<(), (StatusCode, &'static str)> {
    let top_types = strings(&manifest["types"]);
    let top_prefixes = strings(&manifest["idPrefixes"]);
    let declaration = manifest["resources"].as_array().into_iter().flatten().find(|resource| {
        resource.as_str() == Some(name) || resource.get("name").and_then(Value::as_str) == Some(name)
    });
    let Some(declaration) = declaration else {
        return Err((StatusCode::NOT_FOUND, "resource_not_found"));
    };
    let types = declaration.get("types").map(strings).unwrap_or(top_types);
    let prefixes = declaration.get("idPrefixes").map(strings).unwrap_or(top_prefixes);
    if !types.is_empty() && !types.iter().any(|value| value == ty) {
        return Err((StatusCode::NOT_FOUND, "resource_not_found"));
    }
    if let Some(id) = id {
        if !prefixes.is_empty() && !prefixes.iter().any(|prefix| id.starts_with(prefix)) {
            return Err((StatusCode::NOT_FOUND, "resource_not_found"));
        }
    }
    Ok(())
}

fn arguments(request: &Value) -> Result<Map<String, Value>, (StatusCode, &'static str)> {
    let arguments = request
        .get("arguments")
        .and_then(Value::as_object)
        .ok_or((StatusCode::BAD_REQUEST, "bad_request"))?;
    if arguments.values().all(|value| {
        value.is_string() || value.as_array().is_some_and(|values| values.iter().all(Value::is_string))
    }) {
        Ok(arguments.clone())
    } else {
        Err((StatusCode::BAD_REQUEST, "bad_request"))
    }
}

fn validate_arguments(
    arguments: &Map<String, Value>,
    declarations: &[Value],
) -> Result<(), (StatusCode, &'static str)> {
    for declaration in declarations {
        let Some(name) = declaration.get("name").and_then(Value::as_str) else { continue };
        if declaration.get("isRequired").and_then(Value::as_bool) == Some(true)
            && !arguments.contains_key(name)
        {
            return Err((StatusCode::BAD_REQUEST, "missing_required_extra"));
        }
    }
    if arguments.keys().all(|key| {
        declarations.iter().any(|declaration| declaration.get("name").and_then(Value::as_str) == Some(key))
    }) {
        Ok(())
    } else {
        Err((StatusCode::BAD_REQUEST, "unknown_extra"))
    }
}

fn encode_arguments(arguments: &Map<String, Value>, declarations: &[Value]) -> Vec<(String, String)> {
    let mut ordered = Vec::new();
    for declaration in declarations {
        if let Some(name) = declaration.get("name").and_then(Value::as_str) {
            if let Some(value) = arguments.get(name) {
                push_argument(&mut ordered, name, value);
            }
        }
    }
    for (name, value) in arguments {
        if !ordered.iter().any(|(key, _)| key == name) {
            push_argument(&mut ordered, name, value);
        }
    }
    ordered
}

fn push_argument(out: &mut Vec<(String, String)>, name: &str, value: &Value) {
    if let Some(value) = value.as_str() {
        out.push((name.to_owned(), value.to_owned()));
    } else if let Some(values) = value.as_array() {
        for value in values.iter().filter_map(Value::as_str) {
            out.push((name.to_owned(), value.to_owned()));
        }
    }
}

#[async_trait]
trait Reader: Send + Sync {
    async fn get(&self, addon: &ReadAddon, path: &[&str], arguments: &[(String, String)]) -> Option<Value>;
}

struct Network;

#[async_trait]
impl Reader for Network {
    async fn get(&self, addon: &ReadAddon, path: &[&str], arguments: &[(String, String)]) -> Option<Value> {
        fetch(addon, path, arguments).await
    }
}

async fn fetch(addon: &ReadAddon, path: &[&str], arguments: &[(String, String)]) -> Option<Value> {
    let url = resource_url(addon, path, arguments)?;
    den_scout::sources::new_source_client().json(url).await.ok()
}

pub(crate) fn resource_url(
    addon: &ReadAddon,
    path: &[&str],
    arguments: &[(String, String)],
) -> Option<reqwest::Url> {
    let mut url = reqwest::Url::parse(&addon.url).ok()?;
    {
        let mut segments = url.path_segments_mut().ok()?;
        if path == ["manifest.json"] {
            segments.push("manifest.json");
        } else {
            for part in &path[..path.len().saturating_sub(1)] {
                segments.push(part);
            }
            if arguments.is_empty() {
                segments.push(&format!("{}.json", path.last()?));
            } else {
                segments.push(path.last()?);
            }
        }
    }
    if arguments.is_empty() || path == ["manifest.json"] {
        Some(url)
    } else {
        let extra = arguments
            .iter()
            .map(|(key, value)| format!("{}={}", encode(key), encode(value)))
            .collect::<Vec<_>>()
            .join("&");
        reqwest::Url::parse(&format!("{}/{extra}.json", url.as_str().trim_end_matches('/'))).ok()
    }
}

fn encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect::<String>().replace('+', "%20")
}

fn project_manifest(addon: &ReadAddon, manifest: &Value, context: &ProjectionContext) -> Value {
    let manifest = localized(manifest, context);
    let manifest = &manifest;
    let top_types = strings(&manifest["types"]);
    let top_prefixes = strings(&manifest["idPrefixes"]);
    let resources = manifest["resources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|resource| {
            let name = resource.as_str().or_else(|| resource.get("name")?.as_str())?;
            let support = if matches!(name, "catalog" | "meta" | "stream" | "subtitles") {
                "tested"
            } else {
                "declared"
            };
            Some(json!({
                "name":name,
                "types":resource.get("types").map(strings).unwrap_or_else(|| top_types.clone()),
                "idPrefixes":resource.get("idPrefixes").map(strings).unwrap_or_else(|| top_prefixes.clone()),
                "support":support
            }))
        })
        .collect::<Vec<_>>();
    let catalogs = manifest["catalogs"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|catalog| {
            let catalog = localized(catalog, context);
            let catalog = &catalog;
            let extras = catalog["extra"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|extra| {
                    let mut out = json!({
                        "name":extra["name"],
                        "required":extra["isRequired"].as_bool().unwrap_or(false)
                    });
                    if let Some(choices) = extra.get("options") {
                        out["choices"] = choices.clone();
                    }
                    if let Some(limit) = extra.get("optionsLimit") {
                        out["maximumSelections"] = limit.clone();
                    }
                    out
                })
                .collect::<Vec<_>>();
            json!({"type":catalog["type"],"id":catalog["id"],"name":catalog["name"],"extras":extras})
        })
        .collect::<Vec<_>>();
    let configuration = json!({
        "configurable":manifest["behaviorHints"]["configurable"].as_bool().unwrap_or(false),
        "required":manifest["behaviorHints"]["configurationRequired"].as_bool().unwrap_or(false),
        "configured":true,
        "fields":manifest["config"].as_array().into_iter().flatten().map(|field| {
            let field = localized(field, context);
            let field = &field;
            let mut out = json!({
                "key":field["key"],"kind":field["type"],"label":field["title"],
                "required":field["required"].as_bool().unwrap_or(false)
            });
            if let Some(value) = field.get("default") { out["default"] = value.clone(); }
            if field["type"] != "password" {
                if let Some(value) = field.get("options") { out["choices"] = value.clone(); }
            }
            out
        }).collect::<Vec<_>>()
    });
    json!({
        "authority":addon.authority,"manifestId":manifest["id"],"manifestVersion":manifest["version"],
        "name":manifest["name"],"description":manifest["description"],"configuration":configuration,
        "resources":resources,"catalogs":catalogs
    })
}

fn project_meta(
    addon: &ReadAddon,
    meta: &Value,
    details: bool,
    context: &ProjectionContext,
    dispatch: Option<Dispatch<'_>>,
    request: Option<&Value>,
) -> Option<Value> {
    let meta = localized(meta, context);
    let meta = &meta;
    let ty = meta.get("type")?.as_str()?;
    let id = meta.get("id")?.as_str()?;
    let name = meta.get("name")?.as_str()?;
    let identity = content_identity(addon, ty, id);
    let mut out = json!({"identity":identity,"name":name,"external":external(meta, ty),"minimumAge":meta.get("minimumAge").cloned().unwrap_or(Value::Null)});
    let artwork = fields(
        meta,
        &[("poster", "poster"), ("background", "background"), ("logo", "logo"), ("banner", "banner")],
    );
    if !artwork.is_empty() {
        out["artwork"] = Value::Object(artwork);
    }
    let facts = fields(
        meta,
        &[
            ("description", "description"),
            ("releaseInfo", "releaseInfo"),
            ("released", "released"),
            ("runtime", "runtime"),
            ("genres", "genres"),
            ("language", "language"),
            ("country", "country"),
            ("imdbRating", "rating"),
            ("director", "directors"),
            ("cast", "cast"),
            ("writer", "writers"),
            ("awards", "awards"),
        ],
    );
    if !facts.is_empty() {
        out["facts"] = Value::Object(facts);
    }
    if !details {
        return Some(out);
    }
    let mut links = Vec::new();
    if let Some(website) =
        meta.get("website").and_then(Value::as_str).filter(|url| url.starts_with("https://"))
    {
        links
            .push(json!({"label":"Website","category":"website","action":{"kind":"external","url":website}}));
    }
    for link in meta["links"].as_array().into_iter().flatten() {
        if let Some(action) = action(addon, link["url"].as_str()?, &identity) {
            links.push(json!({"label":link["name"],"category":link["category"],"action":action}));
        }
    }
    if !links.is_empty() {
        out["links"] = Value::Array(links);
    }
    if let Some(trailers) = meta.get("trailers") {
        out["trailers"] = trailers.clone();
    }
    let videos = meta["videos"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|video| project_video(addon, &identity, video, context, dispatch, request))
        .collect::<Vec<_>>();
    if !videos.is_empty() {
        out["videos"] = Value::Array(videos);
    }
    let mut behavior = Map::new();
    if let Some(id) = meta["behaviorHints"]["defaultVideoId"].as_str() {
        behavior.insert("defaultVideo".into(), video_identity(&identity, id));
    }
    for key in ["isLive", "hasScheduledVideos"] {
        if let Some(value) = meta["behaviorHints"].get(key) {
            behavior.insert(key.into(), value.clone());
        }
    }
    if !behavior.is_empty() {
        out["behavior"] = Value::Object(behavior);
    }
    Some(out)
}

fn project_video(
    addon: &ReadAddon,
    content: &Value,
    video: &Value,
    context: &ProjectionContext,
    dispatch: Option<Dispatch<'_>>,
    retained_request: Option<&Value>,
) -> Option<Value> {
    let video = localized(video, context);
    let video = &video;
    let id = video.get("id")?.as_str()?;
    let mut out = json!({"identity":video_identity(content,id)});
    for key in [
        "title",
        "released",
        "season",
        "episode",
        "thumbnail",
        "overview",
        "available",
        "startTime",
        "endTime",
        "runtime",
        "genres",
        "director",
        "cast",
        "writer",
        "imdbRating",
    ] {
        if let Some(value) = video.get(key) {
            out[key] = value.clone();
        }
    }
    let mut behavior = Map::new();
    for key in ["isLive", "hasScheduledVideos"] {
        if let Some(value) = video.get(key).or_else(|| video.get("behaviorHints")?.get(key)) {
            behavior.insert(key.into(), value.clone());
        }
    }
    if !behavior.is_empty() {
        out["behavior"] = Value::Object(behavior);
    }
    if video["streams"].is_array() {
        let locator = retained_request
            .and_then(|request| request.get("locator"))
            .cloned()
            .unwrap_or_else(|| json!({"addon":addon.authority,"type":content["type"],"id":content["id"]}));
        let arguments = retained_request
            .and_then(|request| request.get("arguments"))
            .cloned()
            .unwrap_or_else(|| json!({}));
        let request = json!({
            "content":content,
            "video":video_identity(content,id),
            "locator":locator,
            "arguments":arguments
        });
        let projected =
            project_streams(addon, &request, &json!({"streams":video["streams"]}), context, dispatch);
        out["sources"] = projected["sources"].clone();
        out["externalActions"] = projected["externalActions"].clone();
        if let Some(reference) = projected.get("contentRef") {
            out["contentRef"] = reference.clone();
        }
    }
    Some(out)
}

fn project_streams(
    addon: &ReadAddon,
    request: &Value,
    answer: &Value,
    context: &ProjectionContext,
    dispatch: Option<Dispatch<'_>>,
) -> Value {
    let content = request.get("content").cloned().unwrap_or(Value::Null);
    let streams = answer["streams"].as_array().map(Vec::as_slice).unwrap_or_default();
    let links = if dispatch.is_none_or(|dispatch| dispatch.enabled) {
        playable_links(streams, request)
    } else {
        Vec::new()
    };
    let mut sources = Vec::new();
    // Where each playable link was listed, in the addon's order, and its place in Scout's ranking.
    let mut link_slots = Vec::new();
    let mut external_actions = Vec::new();
    let mut dispatchable = false;
    for (index, raw_stream) in streams.iter().enumerate() {
        let stream = localized(raw_stream, context);
        let stream = &stream;
        if let Some(url) = stream.get("externalUrl").and_then(Value::as_str) {
            let label =
                stream.get("name").or_else(|| stream.get("title")).and_then(Value::as_str).unwrap_or("Open");
            if let Some(mut projected) = action(addon, url, &content) {
                if projected["kind"] == "external" {
                    projected["label"] = json!(label);
                    external_actions.push(projected);
                } else {
                    projected.as_object_mut().unwrap().insert("label".into(), json!(label));
                    external_actions.push(projected);
                }
            }
            continue;
        }
        if source_family(stream).is_none() && stream.get("denSource").is_none() {
            continue;
        }
        let id = raw_stream["denSource"]["sourceOptionId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| source_id(addon, request, raw_stream, sources.len()));
        let rank = links.iter().position(|link| link.index == index);
        let link = rank.map(|rank| &links[rank]);
        let executable = link.is_some() || source_executable(raw_stream, dispatch);
        dispatchable |= executable;
        // `availability` travels with the readiness it was stated beside, exactly as given.
        let (readiness, availability, actions) = if executable && stream.get("denSource").is_some() {
            (
                stream["denSource"]["readiness"].as_str().unwrap_or("unknown"),
                stream["denSource"].get("availability"),
                stream["denSource"]["actions"].as_array().cloned().unwrap_or_default(),
            )
        } else if let Some(link) = link {
            (
                link.den_source["readiness"].as_str().unwrap_or("unknown"),
                link.den_source.get("availability"),
                link.den_source["actions"].as_array().cloned().unwrap_or_default(),
            )
        } else if stream.get("denSource").is_some()
            && stream["denSource"].get("contentRef").is_none()
            && !stream["denSource"]["actions"]
                .as_array()
                .is_some_and(|actions| actions.iter().any(|action| action == "play"))
        {
            (
                stream["denSource"]["readiness"].as_str().unwrap_or("unknown"),
                stream["denSource"].get("availability"),
                Vec::new(),
            )
        } else if !executable {
            ("unavailable", None, Vec::new())
        } else {
            ("ready", None, vec![json!("play")])
        };
        let mut source = json!({
            "sourceOptionId":id,
            "readiness":readiness,
            "actions":actions
        });
        if let Some(availability) = availability {
            source["availability"] = availability.clone();
        }
        for key in ["name", "description"] {
            if let Some(value) = stream.get(key) {
                source[key] = value.clone();
            }
        }
        if stream.get("name").is_none() && stream.get("description").is_none() {
            if let Some(value) = stream.get("title") {
                source["legacyTitle"] = value.clone();
            }
        }
        if !executable && source.get("description").is_none() {
            source["description"] = json!("This source type is recognized but cannot be played here.");
        }
        // What Scout read from a link's release name and hints, under what the addon states itself.
        let mut media =
            link.and_then(|link| link.den_source["media"].as_object().cloned()).unwrap_or_default();
        media.extend(stream["denSource"]["media"].as_object().cloned().unwrap_or_default());
        if let Some(size) = stream["behaviorHints"].get("videoSize") {
            media.insert("sizeBytes".into(), size.clone());
        }
        if !media.is_empty() {
            source["media"] = Value::Object(media);
        }
        if let Some(countries) = stream["behaviorHints"].get("countryWhitelist") {
            source["countryRestrictions"] = json!({"allow":countries});
        }
        if let Some(countries) = stream["behaviorHints"].get("countryBlacklist") {
            source["countryRestrictions"] = json!({"deny":countries});
        }
        let subtitles = stream["subtitles"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|track| project_track(track, context))
            .collect::<Vec<_>>();
        if !subtitles.is_empty() {
            source["subtitles"] = Value::Array(subtitles);
        }
        if let Some(group) = stream["behaviorHints"].get("bingeGroup") {
            source["behavior"] = json!({"bingeGroup":group});
        }
        if let Some(rank) = rank {
            link_slots.push((sources.len(), rank));
        }
        sources.push(source);
    }
    // The playable links trade places among themselves into Scout's order; every other source keeps the place the
    // addon gave it.
    let mut ranked = link_slots.clone();
    ranked.sort_by_key(|&(_, rank)| rank);
    let moved: Vec<Value> = ranked.iter().map(|&(slot, _)| std::mem::take(&mut sources[slot])).collect();
    for (&(slot, _), source) in link_slots.iter().zip(moved) {
        sources[slot] = source;
    }
    let mut out = json!({"sources":sources,"externalActions":external_actions});
    if let Some(dispatch) = dispatch.filter(|_| dispatchable) {
        out["contentRef"] = json!(neutral::addon_content_ref(
            dispatch.playback,
            AddonContent {
                owner: dispatch.owner.to_owned(),
                config: dispatch.config.to_owned(),
                scope: dispatch.scope.to_owned(),
                authority: addon.authority.clone(),
                content: request["content"].clone(),
                video: request["video"].clone(),
                locator: request["locator"].clone(),
                arguments: request["arguments"].clone(),
                origin: dispatch.origin.to_owned(),
            },
        ));
    }
    out
}

fn project_subtitles(answer: &Value, context: &ProjectionContext) -> Value {
    let tracks = answer["subtitles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|track| project_track(track, context))
        .collect::<Vec<_>>();
    json!({"tracks":tracks})
}

fn project_track(track: &Value, context: &ProjectionContext) -> Option<Value> {
    let track = localized(track, context);
    let track = &track;
    let mut out = json!({
        "id":track.get("id")?.as_str()?,"language":track.get("lang")?.as_str()?,
        "delivery":{"url":track.get("url")?.as_str()?}
    });
    if let Some(label) = track.get("label") {
        out["label"] = label.clone();
    }
    Some(out)
}

fn action(addon: &ReadAddon, url: &str, current: &Value) -> Option<Value> {
    if let Some(rest) = url.strip_prefix("stremio:///detail/") {
        let mut parts = rest.split('/');
        let ty = decode(parts.next()?)?;
        let id = decode(parts.next()?)?;
        let identity = content_identity(addon, &ty, &id);
        let mut out = json!({"kind":"content","identity":identity});
        if let Some(video) = parts.next().and_then(decode) {
            let content =
                if current["type"] == ty && current["id"] == id { current.clone() } else { identity };
            out["video"] = video_identity(&content, &video);
        }
        return Some(out);
    }
    if let Some(rest) = url.strip_prefix("stremio:///discover/") {
        let mut parts = rest.splitn(3, '/');
        let _transport = decode(parts.next()?)?;
        let ty = decode(parts.next()?)?;
        let catalog_and_query = parts.next()?;
        let (catalog, query) = catalog_and_query
            .split_once('?')
            .map_or((catalog_and_query, None), |(catalog, query)| (catalog, Some(query)));
        let catalog = decode(catalog)?;
        let arguments = query
            .map(|query| {
                url::form_urlencoded::parse(query.as_bytes()).fold(Map::new(), |mut out, (key, value)| {
                    out.insert(key.into_owned(), json!(value));
                    out
                })
            })
            .unwrap_or_default();
        return Some(
            json!({"kind":"catalog","authority":addon.authority,"type":ty,"catalogId":catalog,"arguments":arguments}),
        );
    }
    url.starts_with("https://").then(|| json!({"kind":"external","url":url}))
}

fn decode(value: &str) -> Option<String> {
    url::form_urlencoded::parse(format!("v={value}").as_bytes()).next().map(|(_, value)| value.into_owned())
}

fn source_family(stream: &Value) -> Option<&'static str> {
    if stream["denSource"]["contentRef"].as_str().is_some() {
        return Some("denSource");
    }
    [
        ("url", "url"),
        ("ytId", "ytId"),
        ("infoHash", "infoHash"),
        ("nzbUrl", "nzbUrl"),
        ("rarUrls", "rarUrls"),
        ("zipUrls", "zipUrls"),
        ("7zipUrls", "7zipUrls"),
        ("tgzUrls", "tgzUrls"),
        ("tarUrls", "tarUrls"),
        ("futureLocator", "futureLocator"),
    ]
    .into_iter()
    .find_map(|(key, family)| stream.get(key).is_some_and(|value| !value.is_null()).then_some(family))
}

/// The addon's `url` streams that play, best first, as Scout's pipeline judges and ranks them
/// (`den_scout::sources::rank_addon_streams`), with each `index` into `streams`. No debrid account is passed: Hearth's
/// read path has nothing to play a torrent with, so a stream that names an info hash is left out with the rest.
fn playable_links(streams: &[Value], request: &Value) -> Vec<den_scout::sources::AddonSource> {
    let links: Vec<usize> =
        (0..streams.len()).filter(|&i| source_family(&streams[i]) == Some("url")).collect();
    let candidates: Vec<Value> = links.iter().map(|&i| streams[i].clone()).collect();
    let mut ranked = den_scout::sources::rank_addon_streams(
        &den_scout::config::Config::default(),
        &candidates,
        requested_episode(request),
    );
    for link in &mut ranked {
        link.index = links[link.index];
    }
    ranked
}

/// The season and episode a Stremio video id names in the usual `<id>:<season>:<episode>` form, if it does.
fn requested_episode(request: &Value) -> Option<[i64; 2]> {
    let id = request["locator"]["id"].as_str().or_else(|| request["video"]["id"].as_str())?;
    let mut parts = id.rsplitn(3, ':');
    let episode = parts.next()?.parse().ok()?;
    let season = parts.next()?.parse().ok()?;
    parts.next().map(|_| [season, episode])
}

/// Whether a stream Scout's pipeline does not judge can be played here. A `url` stream is never decided here:
/// `playable_links` is.
fn source_executable(stream: &Value, dispatch: Option<Dispatch<'_>>) -> bool {
    match source_family(stream) {
        Some("denSource") => dispatch.is_some_and(|dispatch| {
            dispatch.enabled
                && stream["denSource"]["contentRef"].as_str().is_some_and(|reference| {
                    dispatch
                        .scout
                        .and_then(|scout| scout.open_content_ref(dispatch.config, reference))
                        .is_some()
                })
        }),
        Some("ytId") => {
            dispatch.is_some_and(|dispatch| dispatch.enabled && dispatch.youtube)
                && stream["ytId"].as_str().is_some_and(|id| {
                    id.len() == 11
                        && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
                })
        }
        _ => false,
    }
}

/// Resolve display facts and, for a group, its authoritative ordered videos without requiring a playable source.
/// The request has already been shape-checked by the jobs boundary; this repeats the identity checks at the addon
/// boundary and applies the same profile policy and localization as ordinary read resources.
pub(crate) async fn resolve_job_target(
    hearth: &Hearth,
    config: &str,
    request: &Value,
    context: &ProjectionContext,
    #[cfg(test)] fixture: Option<&TestReader>,
) -> Result<JobTarget, (StatusCode, &'static str)> {
    let install = hearth.den.open(config).map_err(|_| (StatusCode::BAD_REQUEST, "bad_config"))?;
    let content = request
        .get("content")
        .and_then(Value::as_object)
        .ok_or((StatusCode::BAD_REQUEST, "bad_target_resolution"))?;
    let namespace = content
        .get("namespace")
        .and_then(Value::as_str)
        .ok_or((StatusCode::BAD_REQUEST, "bad_target_resolution"))?;
    #[cfg(test)]
    let reader: &dyn Reader = fixture.map_or(&Network, |reader| reader.0.as_ref());
    #[cfg(not(test))]
    let reader: &dyn Reader = &Network;
    let ty = content
        .get("type")
        .and_then(Value::as_str)
        .ok_or((StatusCode::BAD_REQUEST, "bad_target_resolution"))?;
    let id = content
        .get("id")
        .and_then(Value::as_str)
        .ok_or((StatusCode::BAD_REQUEST, "bad_target_resolution"))?;
    let neutral_tmdb = namespace == "tmdb";
    let (addon_ty, addon_id) = if neutral_tmdb {
        let addon_ty = match ty {
            "movie" => "movie",
            "tv" => "series",
            _ => return Err((StatusCode::BAD_REQUEST, "bad_target_resolution")),
        };
        if id.is_empty() || id.len() > 9 || !id.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err((StatusCode::BAD_REQUEST, "bad_target_resolution"));
        }
        (addon_ty, format!("tmdb:{id}"))
    } else {
        (ty, id.to_owned())
    };
    let candidates = install
        .addons
        .iter()
        .filter(|addon| neutral_tmdb || addon.authority == namespace)
        .collect::<Vec<_>>();
    if candidates.is_empty() {
        return Err((StatusCode::NOT_FOUND, "content_not_available"));
    }
    let mut selected = None;
    for addon in candidates {
        let Some(manifest) = reader.get(addon, &["manifest.json"], &[]).await else { continue };
        if resource_allowed(&manifest, "meta", addon_ty, Some(&addon_id)).is_err() {
            continue;
        }
        let Some(answer) = reader.get(addon, &["meta", addon_ty, &addon_id], &[]).await else {
            continue;
        };
        let Some(raw_meta) = answer.get("meta").filter(|meta| meta.is_object()) else { continue };
        if raw_meta.get("type").and_then(Value::as_str) != Some(addon_ty)
            || raw_meta.get("id").and_then(Value::as_str) != Some(addon_id.as_str())
        {
            continue;
        }
        let approved = if neutral_tmdb {
            context.kid_approvals.contains(&ApprovedContent {
                authority: namespace.to_owned(),
                kind: ty.to_owned(),
                id: id.to_owned(),
            })
        } else {
            context.approves(addon, ty, id)
        };
        if context.allows_with_approval(raw_meta, approved) {
            selected = Some((addon, manifest, raw_meta.clone()));
            break;
        }
    }
    let Some((addon, manifest, raw_meta)) = selected else {
        return Err((StatusCode::NOT_FOUND, "content_not_available"));
    };
    let meta = localized(&raw_meta, context);
    let mut presentation = job_presentation(&meta, None, context)?;
    let kind = request["kind"].as_str().unwrap_or_default();
    let videos = meta["videos"].as_array().cloned().unwrap_or_default();
    let selected = if kind == "season" {
        let group = &request["group"];
        let selected = videos.into_iter().filter(|video| video_in_group(video, group)).collect::<Vec<_>>();
        if selected.is_empty() {
            return Err((StatusCode::NOT_FOUND, "content_not_available"));
        }
        if let Some(season) = selected.first().and_then(|video| video.get("season")).cloned() {
            presentation["season"] = season;
        }
        selected
    } else {
        let video_id =
            request["video"]["id"].as_str().ok_or((StatusCode::BAD_REQUEST, "bad_target_resolution"))?;
        let default_video = meta["behaviorHints"]["defaultVideoId"].as_str();
        match videos.into_iter().find(|video| {
            video["id"] == video_id
                || (neutral_tmdb
                    && if ty == "movie" {
                        video_id == "movie" && default_video == video["id"].as_str()
                    } else {
                        neutral_episode_matches(video, video_id)
                    })
        }) {
            Some(video) => vec![video],
            None if default_video == Some(video_id) => vec![json!({"id":video_id})],
            None if kind == "film" && (video_id == id || (neutral_tmdb && video_id == "movie")) => {
                vec![json!({"id":default_video.unwrap_or(&addon_id)})]
            }
            None => return Err((StatusCode::NOT_FOUND, "content_not_available")),
        }
    };
    let content = Value::Object(content.clone());
    let mut resolved = Vec::with_capacity(selected.len());
    for raw_video in selected {
        let video = localized(&raw_video, context);
        let video_id = video["id"].as_str().ok_or((StatusCode::BAD_GATEWAY, "bad_addon_response"))?;
        let identity = if kind != "season" {
            request["video"].clone()
        } else if neutral_tmdb {
            let season = video["season"].as_u64().ok_or((StatusCode::BAD_GATEWAY, "bad_addon_response"))?;
            let episode = video["episode"].as_u64().ok_or((StatusCode::BAD_GATEWAY, "bad_addon_response"))?;
            video_identity(&content, &format!("episode:{season}:{episode}"))
        } else {
            video_identity(&content, video_id)
        };
        let item_presentation = job_presentation(&meta, Some(&video), context)?;
        let content_ref = if video.get("available").and_then(Value::as_bool) == Some(false) {
            None
        } else {
            job_content_ref(reader, hearth, config, addon, &manifest, (addon_ty, video_id), &raw_video).await
        };
        resolved.push(JobVideo { video: identity, presentation: item_presentation, content_ref });
    }
    let revision_input = json!({
        "content":content,
        "group":request.get("group"),
        "videos":resolved.iter().map(|video| &video.video).collect::<Vec<_>>(),
    });
    let revision = format!(
        "catalog_{:016x}",
        den_http::stable_hash(
            serde_json::to_string(&revision_input).expect("job catalog serializes").as_bytes()
        )
    );
    Ok(JobTarget { presentation, videos: resolved, revision })
}

fn neutral_episode_matches(video: &Value, id: &str) -> bool {
    let mut parts = id.split(':');
    matches!(parts.next(), Some("episode"))
        && parts.next().and_then(|part| part.parse::<u64>().ok()) == video["season"].as_u64()
        && parts.next().and_then(|part| part.parse::<u64>().ok()) == video["episode"].as_u64()
        && parts.next().is_none()
}

fn job_presentation(
    meta: &Value,
    video: Option<&Value>,
    context: &ProjectionContext,
) -> Result<Value, (StatusCode, &'static str)> {
    let name = meta
        .get("name")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or((StatusCode::BAD_GATEWAY, "bad_addon_response"))?;
    let mut out = json!({"name":name,"displayLocale":context.interface_locale});
    let artwork = fields(
        meta,
        &[("poster", "poster"), ("background", "background"), ("logo", "logo"), ("banner", "banner")],
    );
    if !artwork.is_empty() {
        out["artwork"] = Value::Object(artwork);
    }
    if let Some(video) = video {
        if let Some(title) = video.get("title").and_then(Value::as_str).filter(|value| !value.is_empty()) {
            out["videoTitle"] = json!(title);
        }
        for key in ["season", "episode"] {
            if let Some(value) = video.get(key).and_then(Value::as_u64) {
                out[key] = json!(value);
            }
        }
        if out.get("artwork").is_none() {
            if let Some(thumbnail) = video.get("thumbnail").and_then(Value::as_str) {
                out["artwork"] = json!({"poster":thumbnail});
            }
        }
    }
    Ok(out)
}

fn video_in_group(video: &Value, group: &Value) -> bool {
    if video.get("group") == Some(group) || video.get("groupIdentity") == Some(group) {
        return true;
    }
    let Some(group_id) = group.get("id").and_then(Value::as_str) else { return false };
    if video.get("groupId").and_then(Value::as_str) == Some(group_id) {
        return true;
    }
    let Some(season) = video.get("season").and_then(Value::as_u64) else { return false };
    group_id == format!("season:{season}") || group_id.ends_with(&format!(":season:{season}"))
}

async fn job_content_ref(
    reader: &dyn Reader,
    hearth: &Hearth,
    config: &str,
    addon: &ReadAddon,
    manifest: &Value,
    resource: (&str, &str),
    video: &Value,
) -> Option<String> {
    let (ty, video_id) = resource;
    let mut streams = video["streams"].as_array().cloned().unwrap_or_default();
    if streams.is_empty() && resource_allowed(manifest, "stream", ty, Some(video_id)).is_ok() {
        streams = reader.get(addon, &["stream", ty, video_id], &[]).await?["streams"].as_array()?.clone();
    }
    streams.into_iter().find_map(|stream| {
        let reference = stream["denSource"]["contentRef"].as_str()?;
        hearth.scout.as_ref()?.open_content_ref(config, reference).is_some().then(|| reference.to_owned())
    })
}

pub(crate) async fn resolve_playback_source(
    hearth: &Hearth,
    config: &str,
    content: &AddonContent,
    source_option_id: Option<&str>,
    #[cfg(test)] fixture: Option<&TestReader>,
) -> Option<PlaybackSource> {
    let install = hearth.den.open(config).ok()?;
    let addon = install.addons.iter().find(|addon| addon.authority == content.authority)?;
    if content.content["namespace"] != addon.authority
        || content.video["content"] != content.content
        || content.locator["addon"] != addon.authority
    {
        return None;
    }
    #[cfg(test)]
    let reader: &dyn Reader = fixture.map_or(&Network, |reader| reader.0.as_ref());
    #[cfg(not(test))]
    let reader: &dyn Reader = &Network;
    let manifest = reader.get(addon, &["manifest.json"], &[]).await?;
    let ty = content.locator["type"].as_str()?;
    let id = content.locator["id"].as_str()?;
    let arguments = content.arguments.as_object()?.clone();
    let streams = match content.origin.as_str() {
        "stream" => {
            resource_allowed(&manifest, "stream", ty, Some(id)).ok()?;
            reader.get(addon, &["stream", ty, id], &encode_arguments(&arguments, &[])).await?["streams"]
                .as_array()?
                .clone()
        }
        "metadata" => {
            resource_allowed(&manifest, "meta", ty, Some(id)).ok()?;
            let answer = reader.get(addon, &["meta", ty, id], &encode_arguments(&arguments, &[])).await?;
            let video_id = content.video["id"].as_str()?;
            answer["meta"]["videos"].as_array()?.iter().find(|video| video["id"] == video_id)?["streams"]
                .as_array()?
                .clone()
        }
        _ => return None,
    };
    let request = json!({
        "content":content.content,
        "video":content.video,
        "locator":content.locator,
        "arguments":content.arguments,
    });
    let dispatch = Dispatch {
        playback: &hearth.playback,
        scout: hearth.scout.as_ref(),
        enabled: hearth.playback.enabled(),
        owner: "",
        config,
        scope: "",
        origin: "",
        youtube: neutral::youtube_available(hearth),
    };
    let links = if dispatch.enabled { playable_links(&streams, &request) } else { Vec::new() };
    let mut occurrence = 0;
    streams.into_iter().enumerate().find_map(|(index, stream)| {
        if stream.get("externalUrl").is_some() {
            return None;
        }
        let id = stream["denSource"]["sourceOptionId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| source_id(addon, &request, &stream, occurrence));
        occurrence += 1;
        if source_option_id.is_some_and(|wanted| wanted != id) {
            return None;
        }
        match links.iter().find(|link| link.index == index) {
            Some(link) => Some(PlaybackSource { direct: link.locator.direct().map(str::to_owned), stream }),
            None => {
                source_executable(&stream, Some(dispatch)).then_some(PlaybackSource { stream, direct: None })
            }
        }
    })
}

/// The stream a playback picked, and the link Scout's pipeline judged it plays from when it is a direct one.
pub(crate) struct PlaybackSource {
    pub(crate) stream: Value,
    pub(crate) direct: Option<String>,
}

fn content_identity(addon: &ReadAddon, ty: &str, id: &str) -> Value {
    json!({"namespace":addon.authority,"type":ty,"id":id})
}

fn video_identity(content: &Value, id: &str) -> Value {
    json!({"content":content,"id":id})
}

fn external(meta: &Value, ty: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for (field, namespace) in
        [("imdb_id", "imdb"), ("imdbId", "imdb"), ("moviedb_id", "tmdb"), ("tmdbId", "tmdb")]
    {
        if let Some(id) = meta.get(field).and_then(|value| {
            value.as_str().map(str::to_owned).or_else(|| value.as_u64().map(|id| id.to_string()))
        }) {
            let identity = json!({"namespace":namespace,"type":ty,"id":id});
            if !out.contains(&identity) {
                out.push(identity);
            }
        }
    }
    out
}

fn fields(value: &Value, names: &[(&str, &str)]) -> Map<String, Value> {
    names
        .iter()
        .filter_map(|(from, to)| value.get(*from).cloned().map(|value| ((*to).into(), value)))
        .collect()
}

fn localized(value: &Value, context: &ProjectionContext) -> Value {
    let mut out = value.clone();
    let Some(base) = out.as_object_mut() else { return out };
    let Some(overrides) = value["localized"][&context.interface_locale].as_object() else { return out };
    base.extend(overrides.clone());
    out
}

/// A stock Stremio stream has no identity of its own. Build one from stable presentation and locator kinds, never
/// locator values: signed media and subtitle URLs routinely renew while the playback choice remains the same.
fn source_id(addon: &ReadAddon, request: &Value, stream: &Value, occurrence: usize) -> String {
    let mut presentation =
        fields(stream, &[("name", "name"), ("description", "description"), ("title", "title")]);
    let locator_kinds =
        ["url", "ytId", "infoHash", "nzbUrl", "rarUrls", "zipUrls", "7zipUrls", "tgzUrls", "tarUrls"]
            .into_iter()
            .filter(|key| stream.get(*key).is_some_and(|value| !value.is_null()))
            .collect::<Vec<_>>();
    presentation.insert("locatorKinds".into(), json!(locator_kinds));
    let hints = fields(
        &stream["behaviorHints"],
        &[
            ("videoSize", "videoSize"),
            ("countryWhitelist", "countryWhitelist"),
            ("countryBlacklist", "countryBlacklist"),
            ("bingeGroup", "bingeGroup"),
        ],
    );
    if !hints.is_empty() {
        presentation.insert("behaviorHints".into(), Value::Object(hints));
    }
    let subtitles = stream["subtitles"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|track| fields(track, &[("id", "id"), ("lang", "lang"), ("label", "label")]))
        .collect::<Vec<_>>();
    if !subtitles.is_empty() {
        presentation.insert("subtitles".into(), json!(subtitles));
    }
    if let Some(extension) = stream["denSource"].as_object() {
        let extension = fields(
            &Value::Object(extension.clone()),
            &[("readiness", "readiness"), ("actions", "actions"), ("media", "media")],
        );
        if !extension.is_empty() {
            presentation.insert("denSource".into(), Value::Object(extension));
        }
    }
    let bytes = serde_json::to_vec(&(
        addon.authority.as_str(),
        &request["content"],
        &request["video"],
        presentation,
        occurrence,
    ))
    .unwrap_or_default();
    format!("src_{}", hex(&Blake2s256::digest(bytes)[..16]))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn strings(value: &Value) -> Vec<String> {
    value.as_array().into_iter().flatten().filter_map(|value| value.as_str().map(str::to_owned)).collect()
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str, (StatusCode, &'static str)> {
    value.get(key).and_then(Value::as_str).ok_or((StatusCode::BAD_REQUEST, "bad_request"))
}

fn bad_request() -> Response<Body> {
    response_json(StatusCode::BAD_REQUEST, &json!({"error":"bad_request"}))
}

fn compatibility(enabled: bool, managed: bool, youtube: bool) -> Value {
    json!([
        {"feature":"catalog, pagination and search","support":"tested"},
        {"feature":"metadata, episode videos and inline streams","support":"tested"},
        {"feature":"stream and subtitle projection with binge continuity","support":"tested"},
        {"feature":"source.url","recognized":true,"executable":enabled,"tested":true},
        {"feature":"source.url-with-den-extension","recognized":true,"executable":enabled,"tested":true},
        {"feature":"source.url.proxyHeaders","recognized":true,"executable":false,"tested":false},
        {"feature":"source.denSource","recognized":true,"executable":enabled && managed,"tested":true},
        {"feature":"source.ytId","recognized":true,"executable":enabled && youtube,"tested":true},
        {"feature":"source.externalUrl","recognized":true,"executable":true,"tested":true},
        {"feature":"source.infoHash","recognized":true,"executable":false,"tested":false},
        {"feature":"source.nzbUrl","recognized":true,"executable":false,"tested":false},
        {"feature":"source.rarUrls","recognized":true,"executable":false,"tested":false},
        {"feature":"source.zipUrls","recognized":true,"executable":false,"tested":false},
        {"feature":"source.7zipUrls","recognized":true,"executable":false,"tested":false},
        {"feature":"source.tgzUrls","recognized":true,"executable":false,"tested":false},
        {"feature":"source.tarUrls","recognized":true,"executable":false,"tested":false},
        {"feature":"source.futureLocator","recognized":true,"executable":false,"tested":false},
        {"feature":"live channels and scheduled-video hints","support":"tested"},
        {"feature":"addon catalogs, player/library callbacks and EPG activity","support":"declared"}
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    use base64::Engine;
    use http_body_util::Full;

    use crate::application::{Hearth, Limits, Options};
    use crate::den::Den;

    const AUTHORITY: &str = "addon:11111111111111111111111111111111";

    fn addon() -> ReadAddon {
        ReadAddon { authority: AUTHORITY.into(), url: "https://stock.invalid/config".into() }
    }

    fn owner_context(locale: &str) -> ProjectionContext {
        ProjectionContext {
            interface_locale: locale.into(),
            profile_id: "owner".into(),
            role: Some("owner".into()),
            content_policy: ContentPolicy {
                maximum_age: None,
                unknown_ratings: "allow".into(),
                revision: "policy-7".into(),
            },
            kid_approvals: HashSet::new(),
        }
    }

    fn kid_context(approvals: &[(&str, &str)]) -> ProjectionContext {
        ProjectionContext {
            interface_locale: "en-US".into(),
            profile_id: "kid".into(),
            role: Some("kid".into()),
            content_policy: ContentPolicy {
                maximum_age: Some(12),
                unknown_ratings: "block".into(),
                revision: "policy-9".into(),
            },
            kid_approvals: approvals
                .iter()
                .map(|(kind, id)| ApprovedContent {
                    authority: AUTHORITY.into(),
                    kind: (*kind).into(),
                    id: (*id).into(),
                })
                .collect(),
        }
    }

    fn gate_headers(product: &str, client: i64, contract: i64, wire: i64) -> hyper::HeaderMap {
        let mut headers = hyper::HeaderMap::new();
        headers.insert("x-den-client", product.parse().unwrap());
        headers.insert("x-den-client-version", client.into());
        headers.insert("x-den-read-resources", contract.into());
        headers.insert("x-den-library-wire", wire.into());
        headers
    }

    #[test]
    fn capability_cutover_and_cors_are_pinned() {
        assert_eq!(capabilities(&Method::GET, &gate_headers("apple-tv", 1534, 1, 6)).status(), 200);
        assert_eq!(capabilities(&Method::GET, &gate_headers("web", 411, 1, 6)).status(), 200);
        assert_eq!(capabilities(&Method::GET, &gate_headers("apple-tv", 1533, 1, 6)).status(), 426);
        assert_eq!(capabilities(&Method::GET, &gate_headers("apple-tv", 1534, 0, 6)).status(), 426);
        assert_eq!(capabilities(&Method::GET, &gate_headers("apple-tv", 1534, 1, 5)).status(), 426);
        let preflight = capabilities(&Method::OPTIONS, &hyper::HeaderMap::new());
        assert_eq!(preflight.status(), 204);
        assert_eq!(preflight.headers()["access-control-allow-origin"], "*");
        assert!(preflight.headers()["access-control-allow-methods"].to_str().unwrap().contains("POST"));
    }

    fn fixture_manifest() -> Value {
        json!({
            "id":"org.example.stock","version":"2.4.0","name":"Stock Addon","description":"Original",
            "types":["series","movie"],"idPrefixes":["stock:","tmdb:"],
            "resources":["catalog",{"name":"meta","types":["series","movie"],"idPrefixes":["stock:","tmdb:"]},{"name":"stream","types":["series","movie"]},"subtitles",{"name":"calendar-sync","types":["series"]}],
            "catalogs":[{"type":"series","id":"originals","name":"Original series","extra":[{"name":"search"},{"name":"skip"},{"name":"country","isRequired":true}]}],
            "behaviorHints":{"configurable":true,"configurationRequired":true},
            "config":[{"key":"token","type":"password","title":"Token","required":true}],
            "jobVideos":[
                {"id":"stock:jobs:s1e1","title":"Pilot","season":1,"episode":1,"groupId":"stock:jobs:season:1"},
                {"id":"stock:jobs:s1e2","title":"Still Water","season":1,"episode":2,"groupId":"stock:jobs:season:1","available":false}
            ]
        })
    }

    #[test]
    fn manifest_projection_keeps_dispatch_contract_and_unsupported_epg_visible() {
        let manifest = fixture_manifest();
        let projected = project_manifest(&addon(), &manifest, &owner_context("en-US"));
        assert_eq!(projected["authority"], AUTHORITY);
        assert_eq!(projected["resources"][0]["idPrefixes"], json!(["stock:", "tmdb:"]));
        assert_eq!(projected["resources"][4]["support"], "declared");
        assert_eq!(projected["catalogs"][0]["extras"][2], json!({"name":"country","required":true}));
        assert!(projected["configuration"]["fields"][0].get("choices").is_none());
    }

    #[test]
    fn addon_owned_metadata_live_videos_streams_and_subtitles_reach_neutral_boundary() {
        let meta = json!({
            "id":"stock:shared","type":"series","name":"Harbor Lights","background":"https://images.invalid/bg.jpg",
            "behaviorHints":{"defaultVideoId":"stock:shared:live","isLive":true,"hasScheduledVideos":true},
            "videos":[{"id":"stock:shared:live","title":"Harbor Live","isLive":true,"streams":[{"title":"Live channel","url":"https://media.invalid/live.m3u8"}]},{"id":"stock:shared:s1e2","title":"Storm","season":1,"episode":2}]
        });
        let context = owner_context("en-US");
        let projected = project_meta(&addon(), &meta, true, &context, None, None).unwrap();
        assert_eq!(projected["identity"], json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"}));
        assert_eq!(projected["external"], json!([]), "missing TMDB mapping keeps the item");
        assert_eq!(projected["videos"][0]["identity"]["id"], "stock:shared:live");
        assert_eq!(projected["videos"][0]["sources"][0]["readiness"], "ready");
        assert_eq!(projected["behavior"]["hasScheduledVideos"], true);

        let request = json!({"content":projected["identity"],"video":projected["videos"][0]["identity"]});
        let streams = project_streams(
            &addon(),
            &request,
            &json!({"streams":[{
            "name":"1080p","description":"Preparing","denSource":{"sourceOptionId":"src_provider","readiness":"preparing","availability":"weak","actions":[],"media":{"container":"mp4"}},
            "subtitles":[{"id":"embedded-es","lang":"spa","url":"https://media.invalid/es.vtt"}],
            "behaviorHints":{"bingeGroup":"stock-1080p","videoSize":734003200,"countryWhitelist":["ury"]}
        },{"title":"Legacy","url":"https://media.invalid/episode.m3u8"},{"name":"Watch","externalUrl":"https://watch.invalid/title/7"}]}),
            &context,
            None,
        );
        assert_eq!(streams["sources"][0]["readiness"], "preparing");
        assert_eq!(streams["sources"][0]["availability"], "weak", "the tier is preserved exactly");
        assert_eq!(
            streams["sources"][1]["availability"], "instant",
            "Scout's facts for a direct link: {streams}"
        );
        assert_eq!(streams["sources"][0]["media"]["sizeBytes"], 734003200);
        assert_eq!(streams["sources"][0]["subtitles"][0]["language"], "spa");
        assert_eq!(streams["sources"][0]["behavior"]["bingeGroup"], "stock-1080p");
        assert_eq!(streams["sources"][1]["legacyTitle"], "Legacy");
        assert_eq!(streams["sources"][1]["readiness"], "ready");
        assert_eq!(streams["sources"][1]["actions"], json!(["play"]));
        assert_eq!(streams["externalActions"][0]["kind"], "external");
        assert!(compatibility(true, false, false)
            .as_array()
            .unwrap()
            .iter()
            .any(|feature| { feature["feature"] == "source.url" && feature["tested"] == true }));

        let tracks = project_subtitles(
            &json!({"subtitles":[{"id":"sub-es","lang":"spa","label":"Español [CC]","url":"https://subs.invalid/es.vtt"}]}),
            &context,
        );
        assert_eq!(tracks["tracks"][0]["delivery"]["url"], "https://subs.invalid/es.vtt");
    }

    #[test]
    fn locale_and_kid_policy_select_projected_catalog_items() {
        let localized = json!({
            "id":"stock:localized","type":"series","name":"Harbor Lights",
            "description":"A coast-town story",
            "localized":{"sv-SE":{"name":"Hamnljus","description":"En berättelse från kusten"}}
        });
        let swedish = owner_context("sv-SE");
        let projected = project_catalog(&addon(), &json!({"metas":[localized]}), &swedish);
        assert_eq!(projected["items"][0]["name"], "Hamnljus");
        assert_eq!(projected["items"][0]["facts"]["description"], "En berättelse från kusten");

        let unknown = json!({"id":"stock:unknown","type":"series","name":"Unknown rating"});
        let mature = json!({"id":"stock:mature","type":"series","name":"Mature title","minimumAge":16});
        let kid = kid_context(&[]);
        assert_eq!(
            project_catalog(&addon(), &json!({"metas":[unknown.clone(),mature]}), &kid)["items"],
            json!([])
        );
        assert_eq!(
            project_catalog(
                &addon(),
                &json!({"metas":[unknown]}),
                &kid_context(&[("series", "stock:unknown")]),
            )["items"][0]["identity"]["id"],
            "stock:unknown"
        );
    }

    #[test]
    fn advertised_den_source_without_state_stays_unknown_and_non_playable() {
        let projected = project_streams(
            &addon(),
            &json!({
                "content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},
                "video":{"content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},"id":"stock:shared:s1e2"}
            }),
            &json!({"streams":[{
                "name":"Not ready yet","url":"https://media.invalid/signed.m3u8",
                "denSource":{"sourceOptionId":"src_pending"}
            }]}),
            &owner_context("en-US"),
            None,
        );
        assert_eq!(projected["sources"][0]["readiness"], "unknown");
        assert_eq!(projected["sources"][0]["actions"], json!([]));
    }

    #[test]
    fn assigned_source_identity_survives_signed_url_refresh() {
        let request = json!({
            "content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},
            "video":{"content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},"id":"stock:shared:s1e2"},
            "locator":{"addon":AUTHORITY,"type":"series","id":"today:mutable"},
            "arguments":{"quality":"1080p"}
        });
        let answer = |signature: &str| {
            json!({"streams":[{
                "name":"1080p","description":"Direct","url":format!("https://media.invalid/movie.m3u8?sig={signature}"),
                "subtitles":[{"id":"es","lang":"spa","url":format!("https://subs.invalid/es.vtt?sig={signature}")}],
                "behaviorHints":{"videoSize":734003200,"bingeGroup":"stock-1080p"}
            }]})
        };
        let context = owner_context("en-US");
        let first = project_streams(&addon(), &request, &answer("first"), &context, None);
        let refreshed = project_streams(&addon(), &request, &answer("second"), &context, None);
        assert_eq!(first["sources"][0]["sourceOptionId"], refreshed["sources"][0]["sourceOptionId"]);
    }

    #[test]
    fn extras_preserve_search_skip_country_and_array_values_in_declaration_order() {
        let declarations = vec![
            json!({"name":"search"}),
            json!({"name":"skip"}),
            json!({"name":"country","isRequired":true}),
            json!({"name":"quality"}),
        ];
        let arguments =
            json!({"country":"UY","skip":"100","search":"harbor lights","quality":["1080p","720p"]})
                .as_object()
                .unwrap()
                .clone();
        validate_arguments(&arguments, &declarations).unwrap();
        assert_eq!(
            encode_arguments(&arguments, &declarations),
            vec![
                ("search".into(), "harbor lights".into()),
                ("skip".into(), "100".into()),
                ("country".into(), "UY".into()),
                ("quality".into(), "1080p".into()),
                ("quality".into(), "720p".into())
            ]
        );
        assert_eq!(
            resource_url(&addon(), &["catalog", "series", "originals"], &encode_arguments(&arguments, &declarations))
                .unwrap()
                .as_str(),
            "https://stock.invalid/config/catalog/series/originals/search=harbor%20lights&skip=100&country=UY&quality=1080p&quality=720p.json"
        );
        assert_eq!(
            resource_url(&addon(), &["stream", "series", "stock:shared:s1e2"], &[]).unwrap().as_str(),
            "https://stock.invalid/config/stream/series/stock:shared:s1e2.json"
        );
        assert_eq!(
            action(
                &addon(),
                "stremio:///discover/https%3A%2F%2Fstock.invalid%2Fmanifest.json/series/originals?genre=Drama",
                &Value::Null,
            )
            .unwrap(),
            json!({"kind":"catalog","authority":AUTHORITY,"type":"series","catalogId":"originals","arguments":{"genre":"Drama"}})
        );
    }

    type Calls = Vec<(String, Vec<(String, String)>)>;

    fn fixture_segment() -> String {
        let config = json!({
            "iid":"s6fLT-p0FJKZgbkp3iEs2w","ep":0,
            "addons":[{"authority":"11111111111111111111111111111111","url":"https://stock.invalid/config"}]
        });
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&config).unwrap())
    }

    fn fixture_managed_segment() -> String {
        let config = json!({
            "iid":"s6fLT-p0FJKZgbkp3iEs2w","ep":0,
            "scout":{"debrid":[{"service":"torbox","token":"tb"}]},
            "addons":[{"authority":"11111111111111111111111111111111","url":"https://stock.invalid/config"}]
        });
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&config).unwrap())
    }

    fn fixture_managed_content_ref() -> String {
        let body = json!({
            "v":1,
            "c":den_scout::util::key_hash(&fixture_managed_segment()),
            "k":"movie",
            "i":"tt0000999"
        });
        format!(
            "content_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&body).unwrap())
        )
    }

    fn fixture_managed_episode_ref(episode: i64) -> String {
        fixture_managed_episode_ref_at(1, episode)
    }

    fn fixture_managed_episode_ref_at(season: i64, episode: i64) -> String {
        let body = json!({
            "v":1,
            "c":den_scout::util::key_hash(&fixture_managed_segment()),
            "k":"series",
            "i":"tt0000999",
            "s":season,
            "e":episode
        });
        format!(
            "content_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(&body).unwrap())
        )
    }

    fn fixture_managed_stream() -> Value {
        json!({
            "name":"Managed source",
            "denSource":{
                "sourceOptionId":"src_exact",
                "contentRef":fixture_managed_content_ref(),
                "readiness":"ready",
                "actions":["play"]
            }
        })
    }

    struct Fixture {
        manifest: Mutex<Value>,
        calls: Mutex<Calls>,
    }

    #[async_trait]
    impl Reader for Fixture {
        async fn get(
            &self,
            _addon: &ReadAddon,
            path: &[&str],
            arguments: &[(String, String)],
        ) -> Option<Value> {
            let path = path.join("/");
            self.calls.lock().unwrap().push((path.clone(), arguments.to_vec()));
            let occurrence = self.calls.lock().unwrap().iter().filter(|(called, _)| called == &path).count();
            match path.as_str() {
                "manifest.json" => Some(self.manifest.lock().unwrap().clone()),
                "catalog/series/originals" => Some(json!({"metas":[{
                    "id":if arguments.iter().any(|pair| pair == &("skip".into(),"100".into())) { "stock:page-2" } else { "stock:shared" },
                    "type":"series","name":"Harbor Lights",
                    "localized":{"sv-SE":{"name":"Hamnljus"}}
                }]})),
                "meta/series/stock:shared" => Some(json!({"meta":{
                    "id":"stock:shared","type":"series","name":"Harbor Lights","minimumAge":16,
                    "behaviorHints":{"defaultVideoId":"stock:shared:live","isLive":true,"hasScheduledVideos":true},
                    "videos":[{"id":"stock:shared:live","title":"Harbor Live","isLive":true},{"id":"stock:shared:s1e2","title":"Storm","season":1,"episode":2}]
                }})),
                "meta/series/stock:jobs" => Some(json!({"meta":{
                    "id":"stock:jobs","type":"series","name":"Harbor Lights","minimumAge":16,
                    "poster":"https://images.invalid/harbor.jpg",
                    "localized":{"es-UY":{"name":"Luces del puerto"}},
                    "videos":self.manifest.lock().unwrap()["jobVideos"].clone()
                }})),
                "meta/series/tmdb:1399" => Some(json!({"meta":{
                    "id":"tmdb:1399","type":"series","name":"Show Name","minimumAge":12,
                    "videos":[
                        {"id":"tmdb:1399:2:1","title":"Episode 1","season":2,"episode":1},
                        {"id":"tmdb:1399:2:2","title":"Episode 2","season":2,"episode":2,"available":false}
                    ]
                }})),
                "meta/series/stock:default" => Some(json!({"meta":{
                    "id":"stock:default","type":"series","name":"One-off special",
                    "behaviorHints":{"defaultVideoId":"stock:default:only"}
                }})),
                "meta/series/stock:retained-locator"
                    if arguments.iter().any(|pair| pair == &("edition".into(), "director".into())) =>
                {
                    Some(json!({"meta":{
                        "id":"stock:retained","type":"series","name":"Retained request",
                        "videos":[{"id":"stock:retained:director","title":"Director cut","streams":[{
                            "name":"Director cut","url":"https://media.invalid/director-cut.mp4"
                        }]}]
                    }}))
                }
                "stream/series/stock:shared:live" => Some(json!({"streams":[{
                    "name":"1080p","url":"https://media.invalid/live.m3u8",
                    "localized":{"en-US":{"name":"Localized 1080p"}},
                    "subtitles":[{"id":"embedded-es","lang":"spa","label":"Español [CC]","url":"https://media.invalid/es.srt"}],
                    "behaviorHints":{"bingeGroup":"Stock | 1080p","filename":"Harbor.Live.mp4","videoSize":734003200}
                },{
                    "name":"Open guide","externalUrl":"https://watch.invalid/harbor"
                },{
                    "name":"Trailer","ytId":"dQw4w9WgXcQ",
                    "localized":{"en-US":{"name":"Localized trailer"}}
                }]})),
                "stream/series/stock:managed" => Some(json!({"streams":[fixture_managed_stream()]})),
                "stream/series/stock:jobs:s1e1" => Some(json!({"streams":[{
                    "name":"Managed episode","denSource":{
                        "sourceOptionId":"src_jobs_s1e1","contentRef":fixture_managed_episode_ref(1),
                        "readiness":"ready","actions":["play"]
                    }
                }]})),
                "stream/series/stock:jobs:s1e2" | "stream/series/stock:jobs:s1e3" => {
                    let episode =
                        path.rsplit_once("s1e").and_then(|(_, episode)| episode.parse::<i64>().ok())?;
                    let available = self.manifest.lock().unwrap()["jobVideos"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|video| video["id"] == format!("stock:jobs:s1e{episode}"))
                        .and_then(|video| video["available"].as_bool())
                        .unwrap_or(false);
                    Some(if available {
                        json!({"streams":[{"name":"Managed episode","denSource":{
                            "sourceOptionId":format!("src_jobs_s1e{episode}"),
                            "contentRef":fixture_managed_episode_ref(episode),
                            "readiness":"ready","actions":["play"]
                        }}]})
                    } else {
                        json!({"streams":[]})
                    })
                }
                "stream/series/tmdb:1399:2:1" => Some(json!({"streams":[{
                    "name":"Managed episode","denSource":{
                        "sourceOptionId":"src_tmdb_s2e1","contentRef":fixture_managed_episode_ref_at(2, 1),
                        "readiness":"ready","actions":["play"]
                    }
                }]})),
                "stream/series/tmdb:1399:2:2" => Some(json!({"streams":[]})),
                "stream/series/stock:default:only" => Some(json!({"streams":[{
                    "name":"Managed special","denSource":{
                        "sourceOptionId":"src_default","contentRef":fixture_managed_episode_ref(1),
                        "readiness":"ready","actions":["play"]
                    }
                }]})),
                "stream/series/stock:recovering" if occurrence == 2 => None,
                "stream/series/stock:recovering" => Some(json!({"streams":[fixture_managed_stream()]})),
                "stream/movie/stock:ranked" => Some(json!({"streams":[{
                    "title":"Harbor.Lights.2024.720p.WEB-DL.x264","url":"https://media.invalid/720.mp4"
                },{
                    "title":"Harbor.Lights.2024.1080p.WEB-DL.x264","url":"http://media.invalid/plain.mp4"
                },{
                    "title":"Harbor.Lights.2024.2160p.WEB-DL.HDR.HEVC","url":"https://media.invalid/2160.mkv",
                    "behaviorHints":{"filename":"Harbor.Lights.2024.2160p.WEB-DL.HDR.HEVC.mkv"}
                },{
                    "title":"Harbor.Lights.2024.1080p.BluRay.x264","url":"https://media.invalid/1080.mp4"
                }]})),
                "stream/movie/stock:torrent" => Some(json!({"streams":[{
                    "name":"Stock","title":"Harbor.Lights.2024.1080p.BluRay.x264",
                    "infoHash":"0123456789abcdef0123456789abcdef01234567"
                }]})),
                "stream/series/stock:transition" => Some(json!({"streams":[{
                    "name":"Direct source","url":"https://media.invalid/transition.mp4"
                },fixture_managed_stream()]})),
                "subtitles/series/stock:shared:live" => Some(json!({"subtitles":[
                    {"id":"sub-es","lang":"spa","label":"Español [CC]","url":"https://subs.invalid/es.vtt"}
                ]})),
                _ => None,
            }
        }
    }

    fn fixture_hearth() -> (std::sync::Arc<Hearth>, String) {
        let segment = fixture_segment();
        let den = Den::new(None, false, Default::default(), None, "none");
        let hearth = Hearth::new(
            None,
            None,
            None,
            None,
            den,
            Limits::default(),
            Options { managed_playback: true, ..Default::default() },
        );
        (hearth, segment)
    }

    async fn call(
        reader: &dyn Reader,
        hearth: &Hearth,
        segment: &str,
        operation: &str,
        body: Value,
    ) -> Value {
        let mut request = Request::post(format!("/den/{segment}/read/{operation}"))
            .header("x-den-read-resources", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-library-wire", "6")
            .header("x-den-interface-locale", "en-US")
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        request.extensions_mut().insert(owner_context("en-US"));
        let answer = handle_with(reader, hearth, segment, operation, request).await;
        assert_eq!(answer.status(), StatusCode::OK, "{operation}");
        let bytes = answer.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn public_read_requires_trusted_projection_context() {
        let fixture = Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) };
        let (hearth, segment) = fixture_hearth();
        let request = Request::post(format!("/den/{segment}/read/addons"))
            .header("x-den-read-resources", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-library-wire", "6")
            .header("x-den-interface-locale", "en-US")
            .body(Full::new(Bytes::from_static(b"{}")))
            .unwrap();
        let answer = handle_with(&fixture, &hearth, &segment, "addons", request).await;
        assert_eq!(answer.status(), StatusCode::BAD_REQUEST);
        let bytes = answer.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"], "projection_context_required");
        assert!(
            fixture.calls.lock().unwrap().is_empty(),
            "no addon is fetched before trusted context exists"
        );
    }

    fn routed_fixture_hearth_for(segment: String) -> (Arc<Hearth>, String) {
        let den = Den::new(None, false, Default::default(), None, "none");
        let settings = || {
            let mut settings = den_scout::deps::settings_from_env(|_| String::new());
            settings.cache_dir = String::new();
            settings
        };
        let mut hearth = Hearth::new(
            Some(den_reel::AppState::new(den_reel::Config::from_env())),
            Some(den_subtitles::AppState::new(den_subtitles::Config::from_env())),
            Some(den_remux::AppState::new(den_remux::Config::from_env())),
            Some(crate::scout::Scout::new(settings(), settings(), &den.scout)),
            den,
            Limits::default(),
            Options { managed_playback: true, ..Default::default() },
        );
        let state = Arc::get_mut(&mut hearth).unwrap();
        let remux = Arc::get_mut(state.remux.as_mut().unwrap()).unwrap();
        remux.cfg.public_session_proxy = Some("10.0.0.2".parse().unwrap());
        remux.cfg.edge_secret = Some("edge-secret".into());
        (hearth, segment)
    }

    fn routed_fixture_hearth() -> (Arc<Hearth>, String) {
        routed_fixture_hearth_for(fixture_segment())
    }

    fn projection(locale: &str, maximum_age: Option<u8>, unknown_ratings: &str, approvals: Value) -> Value {
        json!({
            "interfaceLocale":locale,
            "profileId":if maximum_age.is_some() { "kid" } else { "owner" },
            "contentPolicy":{
                "maximumAge":maximum_age,
                "unknownRatings":unknown_ratings,
                "revision":if maximum_age.is_some() { "policy-9" } else { "policy-7" }
            },
            "kidApprovals":approvals
        })
    }

    async fn routed_read(
        hearth: &Arc<Hearth>,
        segment: &str,
        fixture: Arc<Fixture>,
        projection_context: Value,
        operation: &str,
        operation_body: Value,
    ) -> (StatusCode, Value) {
        let body = json!({
            "personal":segment,
            "host":{},
            "projectionContext":projection_context,
            "request":{"method":"POST","path":format!("/read/{operation}"),"body":operation_body}
        });
        let reader: Arc<dyn Reader> = fixture.clone();
        let request = Request::post("/den/_guest")
            .header("content-type", "application/json")
            .header("x-den-edge-secret", "edge-secret")
            .header("x-den-owner", "grant:deadbeef")
            .header("x-den-read-resources", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-library-wire", "6")
            // The authenticated projection envelope, not this outer client header, selects the locale.
            .header("x-den-interface-locale", "en-US")
            .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::handle(hearth.clone(), None, false, request).await;
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn routed_jobs(
        hearth: &Arc<Hearth>,
        segment: &str,
        fixture: Arc<Fixture>,
        locale: &str,
        method: &str,
        path: &str,
        operation_body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut operation = json!({"method":method,"path":path});
        if let Some(body) = operation_body {
            operation["body"] = body;
        }
        let body = json!({
            "personal":segment,
            "host":{},
            "projectionContext":projection(locale, None, "allow", json!([])),
            "request":operation
        });
        let reader: Arc<dyn Reader> = fixture;
        let request = Request::post("/den/_guest")
            .header("content-type", "application/json")
            .header("x-den-edge-secret", "edge-secret")
            .header("x-den-owner", "grant:deadbeef")
            .header("x-den-client", "native")
            .header("x-den-client-generation", "1")
            .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::handle(hearth.clone(), None, false, request).await;
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn jobs_resolve_neutral_tmdb_season_without_client_identity_translation() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _) = routed_fixture_hearth_for(segment.clone());
        hearth.jobs.set_phase_for_test("active");
        let content = json!({"namespace":"tmdb","type":"tv","id":"1399"});
        let group = json!({"content":content,"id":"season:2"});
        let (status, resolved) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"season","content":content,"group":group})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{resolved}");
        assert_eq!(resolved["descriptor"]["content"], content);
        assert_eq!(resolved["descriptor"]["group"], group);

        let (status, started) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs",
            Some(json!({
                "commandId":"jobs-tmdb-season","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"season","target":resolved["target"],"requestedAt":1}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{started}");
        assert_eq!(started["jobIds"].as_array().unwrap().len(), 2);
        let (_, request) = routed_jobs(
            &hearth,
            &segment,
            fixture,
            "en-US",
            "GET",
            &format!("/jobs/requests/{}", started["requestId"].as_str().unwrap()),
            None,
        )
        .await;
        let video_ids = request["targets"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|target| target["video"]["id"].as_str())
            .collect::<Vec<_>>();
        assert_eq!(video_ids, vec!["episode:2:1", "episode:2:2"]);
        assert!(request["targets"]
            .as_array()
            .unwrap()
            .iter()
            .all(|target| { target["content"]["namespace"] == "tmdb" }));
    }

    #[tokio::test]
    async fn jobs_resolve_exact_default_video_when_metadata_has_no_videos_array() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _) = routed_fixture_hearth_for(segment.clone());
        hearth.jobs.set_phase_for_test("active");
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:default"});
        let video = json!({"content":content,"id":"stock:default:only"});
        let (status, resolved) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"episode","content":content,"video":video})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{resolved}");
        assert_eq!(resolved["descriptor"]["video"], video);
        assert!(fixture
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(path, _)| path == "stream/series/stock:default:only"));
    }

    #[tokio::test]
    async fn jobs_repeat_resolution_reconciles_existing_wanted_job_without_second_start() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _) = routed_fixture_hearth_for(segment.clone());
        hearth.jobs.set_phase_for_test("active");
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:jobs"});
        let video = json!({"content":content,"id":"stock:jobs:s1e2"});
        let (_, first) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"episode","content":content,"video":video})),
        )
        .await;
        let (_, started) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs",
            Some(json!({
                "commandId":"jobs-later-source","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"episode","target":first["target"],"requestedAt":1}
            })),
        )
        .await;
        let job_id = started["jobIds"][0].as_str().unwrap().to_owned();
        assert_eq!(hearth.jobs.state_for_test(&job_id).as_deref(), Some("wanted"));
        fixture.manifest.lock().unwrap()["jobVideos"][1]["available"] = json!(true);

        let (status, repeated) = routed_jobs(
            &hearth,
            &segment,
            fixture,
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"episode","content":content,"video":video})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{repeated}");
        assert_eq!(repeated["target"], first["target"]);
        assert_eq!(hearth.jobs.state_for_test(&job_id).as_deref(), Some("queued"));
        assert!(hearth.jobs.has_execution_for_test(&job_id));
    }

    #[tokio::test]
    async fn jobs_resolve_empty_sources_catalogs_and_read_neutral_durable_targets() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _) = routed_fixture_hearth_for(segment.clone());
        hearth.jobs.set_phase_for_test("active");
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:jobs"});
        let episode = json!({"content":content,"id":"stock:jobs:s1e2"});
        let group = json!({"content":content,"id":"stock:jobs:season:1"});
        let policy_reader: Arc<dyn Reader> = fixture.clone();
        let denied = resolve_job_target(
            &hearth,
            &segment,
            &json!({"kind":"episode","content":content,"video":episode}),
            &kid_context(&[]),
            Some(&TestReader(policy_reader)),
        )
        .await;
        assert!(matches!(denied, Err((StatusCode::NOT_FOUND, "content_not_available"))));

        let (status, first) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"episode","content":content,"video":episode})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["descriptor"]["videoTitle"], "Still Water");
        let episode_target = first["target"].clone();

        let (status, localized) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "es-UY",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"episode","content":content,"video":episode})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{localized}");
        assert_eq!(localized["target"], episode_target, "locale cannot re-key the target");
        assert_eq!(localized["descriptor"]["name"], "Luces del puerto");
        assert_eq!(localized["descriptor"]["displayLocale"], "es-UY");

        let (status, unregistered) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs",
            Some(json!({
                "commandId":"jobs-unregistered","cutoverId":"test-cutover","type":"start",
                "arguments":{
                    "kind":"episode",
                    "target":{"kind":"episode","ref":"target_unknown"},
                    "requestedAt":1
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{unregistered}");
        assert_eq!(unregistered["error"], "target_not_registered");

        let (status, season) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"season","content":content,"group":group})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{season}");
        let season_target = season["target"].clone();

        let (status, empty_start) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs",
            Some(json!({
                "commandId":"jobs-empty-episode","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"episode","target":episode_target,"requestedAt":1}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{empty_start}");
        let empty_job = empty_start["jobIds"][0].clone();

        let (status, season_start) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs",
            Some(json!({
                "commandId":"jobs-season","cutoverId":"test-cutover","type":"start",
                "arguments":{"kind":"season","target":season_target,"requestedAt":2}
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{season_start}");
        assert_eq!(season_start["jobIds"].as_array().unwrap().len(), 2);
        let season_request = season_start["requestId"].as_str().unwrap().to_owned();

        fixture.manifest.lock().unwrap()["jobVideos"].as_array_mut().unwrap().push(json!({
            "id":"stock:jobs:s1e3","title":"Low Tide","season":1,"episode":3,
            "groupId":"stock:jobs:season:1","available":false
        }));
        let (status, repeated_season) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"season","content":content,"group":group})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{repeated_season}");
        assert_eq!(repeated_season["target"], season_target);

        let (_, request_read) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "GET",
            &format!("/jobs/requests/{season_request}"),
            None,
        )
        .await;
        assert_eq!(request_read["records"]["jobs"].as_array().unwrap().len(), 3, "{request_read}");
        assert_eq!(request_read["targets"].as_array().unwrap().len(), 4, "{request_read}");

        fixture.manifest.lock().unwrap()["jobVideos"][2]["available"] = json!(true);
        let (status, reconciled_season) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "POST",
            "/jobs/targets/resolve",
            Some(json!({"kind":"season","content":content,"group":group})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{reconciled_season}");
        let (_, reconciled_request) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "GET",
            &format!("/jobs/requests/{season_request}"),
            None,
        )
        .await;
        let episode_three = reconciled_request["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|target| target["video"]["id"] == "stock:jobs:s1e3")
            .unwrap()["target"]["ref"]
            .as_str()
            .unwrap();
        assert!(reconciled_request["records"]["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|job| { job["target"]["ref"] == episode_three && job["state"] == "queued" }));
        assert_eq!(reconciled_request["records"]["references"].as_array().unwrap().len(), 3);

        let (_, job_read) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "GET",
            &format!("/jobs/jobs/{}", empty_job.as_str().unwrap()),
            None,
        )
        .await;
        assert_eq!(job_read["records"]["jobs"][0]["state"], "wanted", "{job_read}");
        assert_eq!(job_read["targets"].as_array().unwrap().len(), 2, "{job_read}");

        let (_, command_read) = routed_jobs(
            &hearth,
            &segment,
            fixture.clone(),
            "en-US",
            "GET",
            "/jobs/commands/jobs-empty-episode",
            None,
        )
        .await;
        assert_eq!(command_read["targets"].as_array().unwrap().len(), 1, "{command_read}");
        assert_eq!(command_read["requestId"], empty_start["requestId"]);

        let (_, list) = routed_jobs(&hearth, &segment, fixture, "en-US", "GET", "/jobs", None).await;
        assert_eq!(list["denJobs"]["targetResolution"], 1);
        assert!(list["targets"].as_array().unwrap().len() >= 4, "{list}");
        let public = serde_json::to_string(&list).unwrap();
        for forbidden in [
            "provider",
            "release",
            "cache",
            "ticket",
            "polling",
            "ranking",
            "migrationReceipts",
            "providerHandoffs",
        ] {
            assert!(!public.contains(forbidden), "public jobs read leaked {forbidden}: {public}");
        }
    }

    async fn routed_playback(
        hearth: &Arc<Hearth>,
        segment: &str,
        fixture: Arc<Fixture>,
        content_ref: &str,
        source_option_id: &str,
    ) -> (StatusCode, Value) {
        routed_playback_operation(
            hearth,
            segment,
            fixture,
            "/playback/sessions",
            json!({
                "v":1,"contentRef":content_ref,"delivery":"lan","requestId":"guest-addon-start-1",
                "selection":{"mode":"explicit","sourceOptionId":source_option_id}
            }),
        )
        .await
    }

    async fn routed_playback_operation(
        hearth: &Arc<Hearth>,
        segment: &str,
        fixture: Arc<Fixture>,
        path: &str,
        operation_body: Value,
    ) -> (StatusCode, Value) {
        let body = json!({
            "personal":segment,
            "host":{},
            "projectionContext":projection("en-US", None, "allow", json!([])),
            "request":{
                "method":"POST","path":path,"body":operation_body
            }
        });
        let reader: Arc<dyn Reader> = fixture;
        let request = Request::post("/den/_guest")
            .header("content-type", "application/json")
            .header("x-den-edge-secret", "edge-secret")
            .header("x-den-owner", "grant:deadbeef")
            .header("x-den-playback-sessions", "1")
            .header("x-den-playback-grants", "close,deliver_lan,replace,retry,start")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-interface-locale", "en-US")
            .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::handle(hearth.clone(), None, false, request).await;
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    async fn local_playback_operation(
        hearth: &Arc<Hearth>,
        segment: &str,
        fixture: Arc<Fixture>,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value) {
        let reader: Arc<dyn Reader> = fixture;
        let request = Request::post(path)
            .header("content-type", "application/json")
            .header("x-den-playback-sessions", "1")
            .header("x-den-playback-grants", "close,deliver_lan,replace,start")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-interface-locale", "en-US")
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::playback::neutral::handle(hearth, segment, path, request).await;
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn trusted_guest_dispatch_carries_locale_and_exact_owner_kid_policy_to_read() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = routed_fixture_hearth();
        let catalog = json!({
            "authority":AUTHORITY,"catalogId":"originals","type":"series","arguments":{"country":"SE"}
        });

        let (status, owner) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            projection("sv-SE", None, "allow", json!([])),
            "catalog",
            catalog.clone(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(owner["items"][0]["name"], "Hamnljus", "trusted locale reached read::handle");

        let kid = projection("en-US", Some(12), "block", json!([]));
        let (status, blocked_catalog) =
            routed_read(&hearth, &segment, fixture.clone(), kid.clone(), "catalog", catalog.clone()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(blocked_catalog["items"], json!([]), "unknown maturity is blocked in discovery");

        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let metadata = json!({
            "authority":AUTHORITY,"content":content,
            "locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared"},"arguments":{}
        });
        let (status, blocked_metadata) =
            routed_read(&hearth, &segment, fixture.clone(), kid.clone(), "metadata", metadata.clone()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(blocked_metadata["error"], "content_not_available");

        let video = json!({"content":content,"id":"stock:shared:live"});
        let item_request = |id: &str, arguments: Value| {
            json!({
                "authority":AUTHORITY,"content":content,"video":video,
                "locator":{"addon":AUTHORITY,"type":"series","id":id},"arguments":arguments
            })
        };
        for (operation, body) in [
            ("sources", item_request("stock:shared:live", json!({"quality":["1080p","720p"]}))),
            ("subtitles", item_request("stock:shared:live", json!({}))),
        ] {
            let (status, blocked) =
                routed_read(&hearth, &segment, fixture.clone(), kid.clone(), operation, body).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{operation} bypassed title policy");
            assert_eq!(blocked["error"], "content_not_available");
        }
        {
            let calls = fixture.calls.lock().unwrap();
            assert!(!calls.iter().any(|(path, _)| path == "stream/series/stock:shared:live"));
            assert!(!calls.iter().any(|(path, _)| path == "subtitles/series/stock:shared:live"));
        }

        let approval = json!([{"namespace":AUTHORITY,"type":"series","id":"stock:shared"}]);
        let approved_kid = projection("en-US", Some(12), "block", approval);
        let (status, approved_catalog) =
            routed_read(&hearth, &segment, fixture.clone(), approved_kid.clone(), "catalog", catalog).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(approved_catalog["items"][0]["identity"]["id"], "stock:shared");

        let (status, approved_metadata) =
            routed_read(&hearth, &segment, fixture.clone(), approved_kid.clone(), "metadata", metadata).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(approved_metadata["videos"][0]["identity"]["id"], "stock:shared:live");

        let (status, approved_sources) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            approved_kid.clone(),
            "sources",
            item_request("stock:shared:live", json!({"quality":["1080p","720p"]})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(approved_sources["sources"][0]["readiness"], "ready");
        assert_eq!(approved_sources["sources"][0]["actions"], json!(["play"]));
        assert!(approved_sources["sources"][0].get("contentRef").is_none());
        assert_eq!(approved_sources["externalActions"][0]["kind"], "external");

        let (status, approved_subtitles) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            approved_kid,
            "subtitles",
            item_request("stock:shared:live", json!({})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(approved_subtitles["tracks"][0]["id"], "sub-es");

        let calls = fixture.calls.lock().unwrap();
        assert!(calls.iter().any(|(path, _)| path == "meta/series/stock:shared"));
        assert!(calls.iter().any(|(path, _)| path == "stream/series/stock:shared:live"));
        assert!(calls.iter().any(|(path, _)| path == "subtitles/series/stock:shared:live"));
    }

    #[tokio::test]
    async fn routed_public_read_cannot_promote_body_or_headers_into_projection_authority() {
        let (hearth, segment) = routed_fixture_hearth();
        let body = json!({"projectionContext":projection("en-US", None, "allow", json!([]))});
        let request = Request::post(format!("/den/{segment}/read/addons"))
            .header("x-den-read-resources", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-library-wire", "6")
            .header("x-den-interface-locale", "en-US")
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::handle(hearth, None, false, request).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap()["error"], "projection_context_required");
    }

    #[tokio::test]
    async fn fixture_addon_runs_every_read_resource_through_the_route_and_refreshes_capabilities() {
        let fixture = Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) };
        let (hearth, segment) = fixture_hearth();

        let addons = call(&fixture, &hearth, &segment, "addons", json!({})).await;
        assert_eq!(addons["addons"][0]["authority"], AUTHORITY);
        assert_eq!(addons["addons"][0]["resources"][4]["support"], "declared");

        let catalog_request = |arguments| {
            json!({
                "authority":AUTHORITY,"catalogId":"originals","type":"series","arguments":arguments
            })
        };
        let first =
            call(&fixture, &hearth, &segment, "catalog", catalog_request(json!({"country":"UY"}))).await;
        let page = call(
            &fixture,
            &hearth,
            &segment,
            "catalog",
            catalog_request(json!({"country":"UY","skip":"100"})),
        )
        .await;
        let search = call(
            &fixture,
            &hearth,
            &segment,
            "catalog",
            catalog_request(json!({"country":"SE","search":"harbor lights"})),
        )
        .await;
        assert_eq!(first["items"][0]["identity"]["id"], "stock:shared");
        assert_eq!(first["items"][0]["external"], json!([]));
        assert_eq!(page["items"][0]["identity"]["id"], "stock:page-2");
        assert_eq!(search["items"][0]["identity"]["namespace"], AUTHORITY);

        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let metadata = call(&fixture, &hearth, &segment, "metadata", json!({
            "authority":AUTHORITY,"content":content,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared"},"arguments":{}
        })).await;
        let video = metadata["videos"][0]["identity"].clone();
        assert_eq!(metadata["videos"][1]["season"], 1);
        assert_eq!(metadata["behavior"]["isLive"], true);
        let sources = call(&fixture, &hearth, &segment, "sources", json!({
            "authority":AUTHORITY,"content":content,"video":video,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{"quality":["1080p","720p"]}
        })).await;
        assert_eq!(sources["sources"][0]["behavior"]["bingeGroup"], "Stock | 1080p");
        assert_eq!(sources["sources"][0]["subtitles"][0]["language"], "spa");
        let subtitles = call(&fixture, &hearth, &segment, "subtitles", json!({
            "authority":AUTHORITY,"content":content,"video":video,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{"videoHash":"0123456789abcdef","videoSize":"734003200","filename":"Harbor.Live.mkv"}
        })).await;
        assert_eq!(subtitles["tracks"][0]["label"], "Español [CC]");

        fixture.manifest.lock().unwrap()["name"] = json!("Stock Addon Reconfigured");
        let refreshed = call(&fixture, &hearth, &segment, "addons", json!({})).await;
        assert_eq!(refreshed["addons"][0]["name"], "Stock Addon Reconfigured");
        assert_eq!(refreshed["addons"][0]["authority"], AUTHORITY);

        let calls = fixture.calls.lock().unwrap();
        assert!(calls.iter().any(|(path, arguments)| {
            path == "catalog/series/originals"
                && arguments
                    == &vec![("search".into(), "harbor lights".into()), ("country".into(), "SE".into())]
        }));
        assert!(calls.iter().any(|(path, arguments)| {
            path == "subtitles/series/stock:shared:live" && arguments.len() == 3
        }));
    }

    #[tokio::test]
    async fn direct_addon_source_dispatches_end_to_end_through_neutral_playback() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = fixture_hearth();
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:shared:live"});
        let answer = call(
            fixture.as_ref(),
            &hearth,
            &segment,
            "sources",
            json!({"authority":AUTHORITY,"content":content,"video":video,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{}}),
        )
        .await;
        let content_ref = answer["contentRef"].as_str().unwrap();
        assert!(content_ref.starts_with("content_addon_"));
        assert!(!content_ref.contains(AUTHORITY), "the neutral locator stays opaque");
        assert_eq!(answer["externalActions"][0]["kind"], "external");
        assert_eq!(answer["externalActions"][0]["url"], "https://watch.invalid/harbor");
        assert_eq!(answer["sources"][0]["name"], "Localized 1080p");
        let refreshed = call(
            fixture.as_ref(),
            &hearth,
            &segment,
            "sources",
            json!({"authority":AUTHORITY,"content":content,"video":video,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{}}),
        )
        .await;
        assert_eq!(refreshed["contentRef"], content_ref, "source refresh keeps opaque continuity");
        let body = json!({
            "v":1,"contentRef":content_ref,"delivery":"lan","requestId":"addon-start-1",
            "selection":{"mode":"explicit","sourceOptionId":answer["sources"][0]["sourceOptionId"]}
        });
        let reader: Arc<dyn Reader> = fixture.clone();
        let request = Request::post("/sessions")
            .header("content-type", "application/json")
            .header("x-den-playback-sessions", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-interface-locale", "en-US")
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::playback::neutral::handle(&hearth, &segment, "/sessions", request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let session: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(session["delivery"]["url"], "https://media.invalid/live.m3u8");
        assert!(session["delivery"]["expiresAt"].as_u64().is_some());
        let continuity = session["continuityId"].as_str().unwrap();
        assert!(continuity.starts_with("continuity_addon_"));
        assert!(continuity.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')));
        assert_eq!(session["tracks"]["subtitles"][0]["language"], "spa");
        assert_eq!(session["tracks"]["subtitles"][0]["label"], "Español [CC]");
        assert_eq!(session["tracks"]["subtitles"][0]["delivery"]["format"], "srt");
        assert!(session["tracks"]["subtitles"][0]["delivery"]["expiresAt"].as_u64().is_some());
        assert!(session.get("authority").is_none());
        assert!(session.get("locator").is_none());

        let (status, next) = local_playback_operation(
            &hearth,
            &segment,
            fixture,
            "/sessions",
            json!({
                "v":1,"contentRef":content_ref,"continuityId":continuity,"delivery":"lan",
                "requestId":"addon-next-start-1",
                "selection":{"mode":"explicit","sourceOptionId":answer["sources"][0]["sourceOptionId"]}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{next}");
        assert_eq!(next["continuityId"], continuity);
    }

    /// A stock addon's `url` streams go through Scout's pipeline on the read path: the links that play are ranked on
    /// media facts and the top one plays, a link nothing can hand a player stays listed as unavailable where the addon
    /// put it, and a torrent-only answer has nothing to play it with no debrid account.
    #[tokio::test]
    async fn stock_addon_links_are_ranked_by_scout_and_the_top_one_plays() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = fixture_hearth();
        let request = |id: &str| {
            let content = json!({"namespace":AUTHORITY,"type":"movie","id":id});
            json!({
                "authority":AUTHORITY,"content":content,"video":{"content":content,"id":id},
                "locator":{"addon":AUTHORITY,"type":"movie","id":id},"arguments":{}
            })
        };
        let answer = call(fixture.as_ref(), &hearth, &segment, "sources", request("stock:ranked")).await;
        let listed: Vec<(&str, &str)> = answer["sources"]
            .as_array()
            .unwrap()
            .iter()
            .map(|source| (source["legacyTitle"].as_str().unwrap(), source["readiness"].as_str().unwrap()))
            .collect();
        assert_eq!(
            listed,
            [
                ("Harbor.Lights.2024.2160p.WEB-DL.HDR.HEVC", "ready"),
                ("Harbor.Lights.2024.1080p.WEB-DL.x264", "unavailable"),
                ("Harbor.Lights.2024.1080p.BluRay.x264", "ready"),
                ("Harbor.Lights.2024.720p.WEB-DL.x264", "ready"),
            ],
            "{answer}"
        );
        assert_eq!(answer["sources"][0]["actions"], json!(["play"]));
        assert_eq!(answer["sources"][0]["media"]["container"], "matroska");
        assert_eq!(answer["sources"][1]["actions"], json!([]));

        let (status, session) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            "/sessions",
            json!({
                "v":1,"contentRef":answer["contentRef"],"delivery":"lan","requestId":"ranked-start-1",
                "selection":{"mode":"explicit","sourceOptionId":answer["sources"][0]["sourceOptionId"]}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
        assert_eq!(session["delivery"]["url"], "https://media.invalid/2160.mkv");
        let (status, refused) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            "/sessions",
            json!({
                "v":1,"contentRef":answer["contentRef"],"delivery":"lan","requestId":"ranked-start-2",
                "selection":{"mode":"explicit","sourceOptionId":answer["sources"][1]["sourceOptionId"]}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{refused}");
        assert_eq!(refused["availability"], "unavailable", "the plain-http link never plays: {refused}");
        assert!(refused.get("delivery").is_none(), "{refused}");

        let torrent = call(fixture.as_ref(), &hearth, &segment, "sources", request("stock:torrent")).await;
        assert_eq!(torrent["sources"][0]["readiness"], "unavailable", "{torrent}");
        assert_eq!(torrent["sources"][0]["actions"], json!([]));
        assert!(torrent.get("contentRef").is_none(), "nothing in the answer plays: {torrent}");
    }

    #[tokio::test]
    async fn addon_only_guest_redeems_the_source_ref_issued_by_routed_read() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = routed_fixture_hearth();
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:shared:live"});
        let (status, sources) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            projection("en-US", None, "allow", json!([])),
            "sources",
            json!({
                "authority":AUTHORITY,"content":content,"video":video,
                "locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, session) = routed_playback(
            &hearth,
            &segment,
            fixture.clone(),
            sources["contentRef"].as_str().unwrap(),
            sources["sources"][0]["sourceOptionId"].as_str().unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
        assert_eq!(session["delivery"]["url"], "https://media.invalid/live.m3u8");
        assert_eq!(
            fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(path, _)| path == "stream/series/stock:shared:live")
                .count(),
            2,
            "playback re-resolves through the personal addon install"
        );
    }

    #[tokio::test]
    async fn guest_addon_opens_managed_source_with_the_personal_install_config() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = routed_fixture_hearth_for(fixture_managed_segment());
        hearth.jobs.set_phase_for_test("active");
        let job_id = hearth.jobs.enqueue_for_test(
            &segment,
            serde_json::from_value(json!({
                "key":"movie:999:-1:-1","imdb":"tt0000999","since":1
            }))
            .unwrap(),
            1,
        );
        assert_eq!(
            hearth.scout.as_ref().unwrap().open_content_ref(&segment, &fixture_managed_content_ref()),
            Some(("tt0000999".into(), None, None))
        );
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:managed"});
        let (status, sources) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            projection("en-US", None, "allow", json!([])),
            "sources",
            json!({
                "authority":AUTHORITY,"content":content,"video":video,
                "locator":{"addon":AUTHORITY,"type":"series","id":"stock:managed"},"arguments":{}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sources["sources"][0]["readiness"], "ready", "{sources}");

        let (status, session) = routed_playback(
            &hearth,
            &segment,
            fixture.clone(),
            sources["contentRef"].as_str().unwrap(),
            sources["sources"][0]["sourceOptionId"].as_str().unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{session}");
        assert_eq!(session["failure"]["code"], "service_unavailable", "{session}");
        assert_eq!(session["jobId"], job_id, "managed playback must claim the durable content job");
        assert_eq!(hearth.jobs.state_for_test(&job_id).as_deref(), Some("failed"));

        hearth.jobs.cancel_for_test(&job_id, 2);
        assert_eq!(
            hearth.jobs.state_for_test(&job_id).as_deref(),
            Some("failed"),
            "cancelling the durable request must retain work owned by the live managed session"
        );
        assert!(hearth.jobs.has_execution_for_test(&job_id));

        let session_id = session["sessionId"].as_str().unwrap();
        let (status, closed) = routed_playback_operation(
            &hearth,
            &segment,
            fixture,
            &format!("/playback/sessions/{session_id}/close"),
            json!({"v":1,"requestId":"guest-addon-close-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{closed}");
        assert_eq!(hearth.jobs.state_for_test(&job_id).as_deref(), Some("cancelled"));
    }

    #[tokio::test]
    async fn recovered_guest_managed_source_claims_durable_ownership_before_retry_execution() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = routed_fixture_hearth_for(fixture_managed_segment());
        hearth.jobs.set_phase_for_test("active");
        let durable_job = hearth.jobs.enqueue_for_test(
            &segment,
            serde_json::from_value(json!({
                "key":"movie:999:-1:-1","imdb":"tt0000999","since":1
            }))
            .unwrap(),
            1,
        );
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:recovering"});
        let (status, sources) = routed_read(
            &hearth,
            &segment,
            fixture.clone(),
            projection("en-US", None, "allow", json!([])),
            "sources",
            json!({
                "authority":AUTHORITY,"content":content,"video":video,
                "locator":{"addon":AUTHORITY,"type":"series","id":"stock:recovering"},"arguments":{}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (status, initial) = routed_playback(
            &hearth,
            &segment,
            fixture.clone(),
            sources["contentRef"].as_str().unwrap(),
            sources["sources"][0]["sourceOptionId"].as_str().unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{initial}");
        assert_ne!(initial["jobId"], durable_job);
        assert_eq!(initial["failure"]["displayText"], "This managed source is no longer available.");

        let session_id = initial["sessionId"].as_str().unwrap();
        let (status, retried) = routed_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            &format!("/playback/sessions/{session_id}/retry"),
            json!({"v":1,"requestId":"guest-addon-retry-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{retried}");
        assert_eq!(retried["jobId"], durable_job, "retry must settle the retained durable job");
        assert_eq!(retried["failure"]["code"], "service_unavailable", "{retried}");

        hearth.jobs.cancel_for_test(&durable_job, 2);
        assert_eq!(hearth.jobs.state_for_test(&durable_job).as_deref(), Some("failed"));
        assert!(hearth.jobs.has_execution_for_test(&durable_job));

        let (status, closed) = routed_playback_operation(
            &hearth,
            &segment,
            fixture,
            &format!("/playback/sessions/{session_id}/close"),
            json!({"v":1,"requestId":"guest-addon-retry-close-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{closed}");
        assert_eq!(hearth.jobs.state_for_test(&durable_job).as_deref(), Some("cancelled"));
    }

    #[tokio::test]
    async fn direct_addon_replacement_claims_and_settles_the_managed_durable_job() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _scratch) = crate::tests::den_addon::facade_early_answer_hearth(
            &segment,
            Arc::new(crate::tests::den_addon::FacadeScoutCalls::default()),
        )
        .await;
        hearth.jobs.set_phase_for_test("active");
        let durable_job = hearth.jobs.enqueue_for_test(
            &segment,
            serde_json::from_value(json!({
                "key":"movie:999:-1:-1","imdb":"tt0000999","since":1
            }))
            .unwrap(),
            1,
        );
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:transition"});
        let sources = call(
            fixture.as_ref(),
            &hearth,
            &segment,
            "sources",
            json!({
                "authority":AUTHORITY,"content":content,"video":video,
                "locator":{"addon":AUTHORITY,"type":"series","id":"stock:transition"},"arguments":{}
            }),
        )
        .await;

        let (status, direct) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            "/sessions",
            json!({
                "v":1,"contentRef":sources["contentRef"],"delivery":"lan","requestId":"transition-start-1",
                "selection":{"mode":"explicit","sourceOptionId":sources["sources"][0]["sourceOptionId"]}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{direct}");
        assert_eq!(direct["availability"], "ready", "{direct}");
        assert_ne!(direct["jobId"], durable_job);

        let session_id = direct["sessionId"].as_str().unwrap();
        let (status, replaced) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            &format!("/sessions/{session_id}/replace"),
            json!({
                "v":1,"delivery":"lan","requestId":"transition-replace-1",
                "selection":{"mode":"explicit","sourceOptionId":"src_exact"}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{replaced}");
        assert_eq!(replaced["availability"], "ready", "{replaced}");
        assert_eq!(replaced["jobId"], durable_job, "replacement must settle the managed durable job");
        assert_eq!(hearth.jobs.state_for_test(&durable_job).as_deref(), Some("completed"));
        assert_eq!(hearth.jobs.playback_owners_for_test(&durable_job), [format!("session:{session_id}")]);
        assert_eq!(hearth.remux.as_ref().unwrap().sessions().len(), 1);

        let (status, shared) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            "/sessions",
            json!({
                "v":1,"preparationHandle":replaced["preparationHandle"],"delivery":"lan",
                "requestId":"transition-shared-start-1"
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{shared}");
        let shared_session = shared["sessionId"].as_str().unwrap();

        let (status, returned_direct) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            &format!("/sessions/{session_id}/replace"),
            json!({
                "v":1,"delivery":"lan","requestId":"transition-replace-direct-1",
                "selection":{"mode":"explicit","sourceOptionId":sources["sources"][0]["sourceOptionId"]}
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{returned_direct}");
        assert_eq!(returned_direct["delivery"]["url"], "https://media.invalid/transition.mp4");
        tokio::task::yield_now().await;
        assert_eq!(
            hearth.remux.as_ref().unwrap().sessions().len(),
            1,
            "the shared managed preparation must keep its backend session"
        );

        hearth.jobs.cancel_for_test(&durable_job, 2);
        assert_eq!(hearth.jobs.state_for_test(&durable_job).as_deref(), Some("completed"));
        let (status, shared_closed) = local_playback_operation(
            &hearth,
            &segment,
            fixture.clone(),
            &format!("/sessions/{shared_session}/close"),
            json!({"v":1,"requestId":"transition-shared-close-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{shared_closed}");
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while !hearth.remux.as_ref().unwrap().sessions().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the last managed owner closes its backend session");

        let (status, closed) = local_playback_operation(
            &hearth,
            &segment,
            fixture,
            &format!("/sessions/{session_id}/close"),
            json!({"v":1,"requestId":"transition-close-1"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{closed}");
        assert!(hearth.jobs.playback_owners_for_test(&durable_job).is_empty());
    }

    #[tokio::test]
    async fn inline_metadata_playback_retains_the_original_locator_and_arguments() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let (hearth, segment) = fixture_hearth();
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:retained"});
        let metadata = call(
            fixture.as_ref(),
            &hearth,
            &segment,
            "metadata",
            json!({
                "authority":AUTHORITY,"content":content,
                "locator":{"addon":AUTHORITY,"type":"series","id":"stock:retained-locator"},
                "arguments":{"edition":"director"}
            }),
        )
        .await;
        let source = &metadata["videos"][0]["sources"][0];
        let body = json!({
            "v":1,"contentRef":metadata["videos"][0]["contentRef"],"delivery":"lan",
            "requestId":"metadata-start-1",
            "selection":{"mode":"explicit","sourceOptionId":source["sourceOptionId"]}
        });
        let reader: Arc<dyn Reader> = fixture.clone();
        let request = Request::post("/sessions")
            .header("content-type", "application/json")
            .header("x-den-playback-sessions", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-interface-locale", "en-US")
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::playback::neutral::handle(&hearth, &segment, "/sessions", request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let session: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(session["delivery"]["url"], "https://media.invalid/director-cut.mp4");
        assert_eq!(
            fixture
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(path, arguments)| {
                    path == "meta/series/stock:retained-locator"
                        && arguments.iter().any(|pair| pair == &("edition".into(), "director".into()))
                })
                .count(),
            2,
            "playback repeats the exact metadata locator and arguments"
        );
    }

    #[tokio::test]
    async fn youtube_addon_source_reaches_reels_real_cached_media_backend() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let temp = tempfile::tempdir().unwrap();
        let mut reel_config = den_reel::Config::from_env();
        reel_config.cache_dir = temp.path().to_path_buf();
        reel_config.play_secret = None;
        reel_config.public_base_url = Some("https://reel.invalid".into());
        let media = b"fixture mp4 bytes";
        std::fs::write(temp.path().join("dQw4w9WgXcQ.mp4"), media).unwrap();
        let reel = den_reel::AppState::new(reel_config);
        let (_, segment) = fixture_hearth();
        let den = Den::new(None, false, Default::default(), None, "none");
        let hearth = Hearth::new(
            Some(reel.clone()),
            None,
            None,
            None,
            den,
            Limits::default(),
            Options { managed_playback: true, ..Default::default() },
        );
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"stock:shared:live"});
        let answer = call(
            fixture.as_ref(),
            &hearth,
            &segment,
            "sources",
            json!({"authority":AUTHORITY,"content":content,"video":video,"locator":{"addon":AUTHORITY,"type":"series","id":"stock:shared:live"},"arguments":{}}),
        )
        .await;
        assert_eq!(answer["sources"][1]["actions"], json!(["play"]));
        assert_eq!(answer["sources"][1]["name"], "Localized trailer");
        let body = json!({
            "v":1,"contentRef":answer["contentRef"],"delivery":"lan","requestId":"youtube-start-1",
            "selection":{"mode":"explicit","sourceOptionId":answer["sources"][1]["sourceOptionId"]}
        });
        let reader: Arc<dyn Reader> = fixture;
        let request = Request::post("/sessions")
            .header("content-type", "application/json")
            .header("x-den-playback-sessions", "1")
            .header("x-den-client", "web")
            .header("x-den-client-version", "411")
            .header("x-den-interface-locale", "en-US")
            .extension(TestReader(reader))
            .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
            .unwrap();
        let response = crate::playback::neutral::handle(&hearth, &segment, "/sessions", request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let session: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(session["delivery"]["url"], "https://reel.invalid/play/dQw4w9WgXcQ.mp4");
        assert!(session["delivery"]["expiresAt"].as_u64().is_some());

        let response = den_reel::handle_request(
            reel,
            Request::get("/play/dQw4w9WgXcQ.mp4").body(http_body_util::Empty::<Bytes>::new()).unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.into_body().collect().await.unwrap().to_bytes(), media.as_slice());
    }

    #[test]
    fn pinned_unsupported_source_families_stay_visible_and_non_playable() {
        let streams = project_streams(
            &addon(),
            &json!({"content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},"video":{"content":{"namespace":AUTHORITY,"type":"series","id":"stock:shared"},"id":"episode"}}),
            &json!({"streams":[
                {"name":"Torrent","infoHash":"0123456789abcdef0123456789abcdef01234567","fileIdx":7},
                {"name":"NZB","nzbUrl":"https://media.invalid/a.nzb","fileMustInclude":"/.mkv$/i"},
                {"name":"RAR","rarUrls":[{"url":"https://media.invalid/a.rar"}]},
                {"name":"ZIP","zipUrls":[{"url":"https://media.invalid/a.zip"}]},
                {"name":"7ZIP","7zipUrls":[{"url":"https://media.invalid/a.7z"}]},
                {"name":"TGZ","tgzUrls":[{"url":"https://media.invalid/a.tgz"}]},
                {"name":"TAR","tarUrls":[{"url":"https://media.invalid/a.tar"}]},
                {"name":"Future","futureLocator":"opaque"},
                {"name":"Headers","url":"https://media.invalid/a.mp4","behaviorHints":{"notWebReady":true,"proxyHeaders":{"request":{"User-Agent":"Fixture"}}}}
            ]}),
            &owner_context("en-US"),
            None,
        );
        assert_eq!(streams["sources"].as_array().unwrap().len(), 9);
        for source in streams["sources"].as_array().unwrap() {
            assert_eq!(source["readiness"], "unavailable");
            assert_eq!(source["actions"], json!([]));
            assert!(source["description"].as_str().is_some_and(|text| text.contains("cannot be played")));
        }
        let neutral = streams.to_string();
        for transport_detail in ["infoHash", "fileIdx", "fileMustInclude", "User-Agent"] {
            assert!(!neutral.contains(transport_detail), "neutral payload leaked {transport_detail}");
        }

        let matrix = compatibility(true, true, true);
        for feature in [
            "source.infoHash",
            "source.nzbUrl",
            "source.rarUrls",
            "source.zipUrls",
            "source.7zipUrls",
            "source.tgzUrls",
            "source.tarUrls",
            "source.futureLocator",
            "source.url.proxyHeaders",
        ] {
            let row = matrix
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["feature"] == feature)
                .unwrap_or_else(|| panic!("missing compatibility row for {feature}"));
            assert_eq!(row["recognized"], true, "{feature}");
            assert_eq!(row["executable"], false, "{feature}");
            assert_eq!(row["tested"], false, "{feature}");
        }
        for feature in [
            "source.url",
            "source.url-with-den-extension",
            "source.denSource",
            "source.ytId",
            "source.externalUrl",
        ] {
            let row = matrix
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["feature"] == feature)
                .unwrap_or_else(|| panic!("missing compatibility row for {feature}"));
            assert_eq!(row["recognized"], true, "{feature}");
            assert_eq!(row["executable"], true, "{feature}");
            assert_eq!(row["tested"], true, "{feature}");
        }
    }

    #[tokio::test]
    async fn member_overlay_serves_read_and_jobs_target_resolve_with_direct_playback_scope() {
        let fixture =
            Arc::new(Fixture { manifest: Mutex::new(fixture_manifest()), calls: Mutex::new(Vec::new()) });
        let segment = fixture_managed_segment();
        let (hearth, _) = routed_fixture_hearth_for(segment.clone());
        hearth.jobs.set_phase_for_test("active");

        let send_member = |owner: &str, body: Value| {
            let hearth = hearth.clone();
            let reader: Arc<dyn Reader> = fixture.clone();
            let owner = owner.to_owned();
            async move {
                let request = Request::post("/den/_guest")
                    .header("content-type", "application/json")
                    .header("x-den-edge-secret", "edge-secret")
                    .header("x-den-owner", owner.as_str())
                    .header("x-den-read-resources", "1")
                    .header("x-den-client", "web")
                    .header("x-den-client-version", "411")
                    .header("x-den-client-generation", "1")
                    .header("x-den-library-wire", "6")
                    .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
                    .extension(TestReader(reader))
                    .body(Full::new(Bytes::from(serde_json::to_vec(&body).unwrap())))
                    .unwrap();
                let response = crate::handle(hearth, None, false, request).await;
                let status = response.status();
                let cache =
                    response.headers().get("cache-control").and_then(|v| v.to_str().ok()).map(str::to_owned);
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                let value: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
                (status, cache, value)
            }
        };

        let ctx = projection("en-US", None, "allow", json!([]));
        let content = json!({"namespace":AUTHORITY,"type":"series","id":"stock:shared"});
        let video = json!({"content":content,"id":"episode:live"});
        for owner in ["household:0123456789abcdef", "edge:lan"] {
            // /read/sources via member overlay (no `host` field, exact den-edge member_read_overlay_body shape).
            let (status, cache, sources) = send_member(
                owner,
                json!({
                    "personal": segment,
                    "projectionContext": ctx,
                    "request": {
                        "method": "POST",
                        "path": "/read/sources",
                        "body": {
                            "authority": AUTHORITY,
                            "content": content,
                            "video": video,
                            "locator": {"addon": AUTHORITY, "type": "series", "id": "stock:shared:live"},
                            "arguments": {}
                        }
                    }
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{owner}: {sources}");
            assert_eq!(cache.as_deref(), Some("no-store"));
            let content_ref = sources["contentRef"].as_str().unwrap();
            let option_id = sources["sources"][0]["sourceOptionId"].as_str().unwrap();

            // Direct member /den/<config>/playback/sessions accepts the dispatch token minted above.
            let reader: Arc<dyn Reader> = fixture.clone();
            let play = Request::post(format!("/den/{segment}/playback/sessions"))
                .header("content-type", "application/json")
                .header("x-den-edge-secret", "edge-secret")
                .header("x-den-owner", owner)
                .header("x-den-playback-sessions", "1")
                .header("x-den-playback-grants", "close,deliver_lan,replace,retry,start")
                .header("x-den-client", "web")
                .header("x-den-client-version", "411")
                .header("x-den-interface-locale", "en-US")
                .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
                .extension(TestReader(reader))
                .body(Full::new(Bytes::from(
                    serde_json::to_vec(&json!({
                        "v": 1,
                        "contentRef": content_ref,
                        "delivery": "lan",
                        "requestId": format!("member-start-{owner}"),
                        "selection": {"mode": "explicit", "sourceOptionId": option_id}
                    }))
                    .unwrap(),
                )))
                .unwrap();
            let play_res = crate::handle(hearth.clone(), None, false, play).await;
            assert_eq!(play_res.status(), StatusCode::OK, "direct member playback for {owner}");

            // /jobs/targets/resolve via member overlay -> direct /den/<config>/jobs start succeeds.
            let tmdb = json!({"namespace":"tmdb","type":"tv","id":"1399"});
            let group = json!({"content":tmdb,"id":"season:2"});
            let (status, cache, resolved) = send_member(
                owner,
                json!({
                    "personal": segment,
                    "projectionContext": ctx,
                    "request": {
                        "method": "POST",
                        "path": "/jobs/targets/resolve",
                        "body": {"kind": "season", "content": tmdb, "group": group}
                    }
                }),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{owner}: {resolved}");
            assert_eq!(cache.as_deref(), Some("no-store"));
            let start = Request::post(format!("/den/{segment}/jobs"))
                .header("content-type", "application/json")
                .header("x-den-edge-secret", "edge-secret")
                .header("x-den-owner", owner)
                .header("x-den-client", "web")
                .header("x-den-client-generation", "1")
                .extension(den_remux::Peer("10.0.0.2".parse().unwrap()))
                .body(Full::new(Bytes::from(
                    serde_json::to_vec(&json!({
                        "commandId": format!("member-season-{owner}"),
                        "cutoverId": "test-cutover",
                        "type": "start",
                        "arguments": {"kind": "season", "target": resolved["target"], "requestedAt": 1}
                    }))
                    .unwrap(),
                )))
                .unwrap();
            let start_res = crate::handle(hearth.clone(), None, false, start).await;
            assert_eq!(start_res.status(), StatusCode::OK, "direct member job start for {owner}");
        }

        // Member overlay must refuse non-empty host, missing projectionContext, and guest-only routes.
        for bad in [
            json!({
                "personal": segment,
                "host": {"den": segment},
                "projectionContext": ctx,
                "request": {"method": "POST", "path": "/read/addons", "body": {}}
            }),
            json!({
                "personal": segment,
                "request": {"method": "POST", "path": "/read/addons", "body": {}}
            }),
            json!({
                "personal": segment,
                "projectionContext": ctx,
                "request": {"method": "GET", "path": "/manifest.json"}
            }),
            json!({
                "personal": segment,
                "projectionContext": ctx,
                "request": {"method": "POST", "path": "/jobs", "body": {}}
            }),
            json!({
                "personal": segment,
                "projectionContext": ctx,
                "request": {"method": "POST", "path": "/playback", "body": {}}
            }),
        ] {
            let (status, _, _) = send_member("household:0123456789abcdef", bad).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
        }

        // Forged or malformed x-den-owner still returns 404.
        for bad_owner in ["forged", "household:", "install:deadbeef"] {
            let (status, _, _) = send_member(
                bad_owner,
                json!({
                    "personal": segment,
                    "projectionContext": ctx,
                    "request": {"method": "POST", "path": "/read/addons", "body": {}}
                }),
            )
            .await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{bad_owner}");
        }
    }
}
