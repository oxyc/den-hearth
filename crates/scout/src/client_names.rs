//! Provider-neutral words for what a client is told. The `torbox_*` and `debrid_*` codes, and the bare `torbox`
//! service id, name one provider; a client that shows them has to keep its own table of providers. Each answer
//! therefore carries a neutral alias beside the old code and the provider's display name beside its id. Both are
//! additive: the old fields stay, so a client that predates them reads the answer as it did.

use serde_json::Value;

use crate::config::DebridService;

/// The neutral alias of a provider-named cause or error code, or `None` for a code that names no provider.
pub fn neutral_code(code: &str) -> Option<&'static str> {
    Some(match code {
        "torbox_item_not_found" => "source_item_not_found",
        "torbox_dolby_vision_unsupported" => "source_dolby_vision_unsupported",
        "torbox_receiver_unsupported" => "source_receiver_unsupported",
        "torbox_refused" => "source_refused",
        "torbox_authentication_failed" => "source_auth_refused",
        "torbox_managed_streaming_unavailable_for_plan" => "source_plan_unsupported",
        "torbox_rate_limited" => "source_rate_limited",
        "torbox_unreachable" => "source_unreachable",
        "torbox_malformed_response" => "source_malformed_response",
        "torbox_unsafe_stream_url" => "source_unsafe_stream_url",
        "torbox_playlist_unavailable" => "source_playlist_unavailable",
        "torbox_unavailable" => "source_service_unavailable",
        "torbox_down" | "debrid_down" => "source_service_down",
        "debrid_slow" => "source_service_slow",
        _ => return None,
    })
}

/// Adds `serviceName` beside a known `service` id and `errorNeutral` beside a provider-named `error`. A body
/// with neither is left as it is.
pub fn name_provider(body: &mut Value) {
    let Some(object) = body.as_object_mut() else { return };
    if let Some(service) = object.get("service").and_then(Value::as_str).and_then(DebridService::parse) {
        object.insert("serviceName".to_owned(), Value::from(service.display_name()));
    }
    if let Some(neutral) = object.get("error").and_then(Value::as_str).and_then(neutral_code) {
        object.insert("errorNeutral".to_owned(), Value::from(neutral));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[cfg(feature = "debrid")]
    use serde_json::json;

    use super::*;
    #[cfg(feature = "debrid")]
    use crate::config::DEBRID_SERVICES;
    use crate::managed_hls::ManagedHlsError;

    #[test]
    fn every_provider_named_code_has_a_neutral_alias_that_names_no_provider() {
        let managed = [
            ManagedHlsError::NotFound,
            ManagedHlsError::DolbyVision,
            ManagedHlsError::ReceiverUnsupported,
            ManagedHlsError::Refused,
            ManagedHlsError::Authentication,
            ManagedHlsError::Entitlement,
            ManagedHlsError::RateLimited { retry_after: None },
            ManagedHlsError::Transport,
            ManagedHlsError::MalformedResponse,
            ManagedHlsError::UnsafeResponse,
            ManagedHlsError::PlaylistUnavailable,
            ManagedHlsError::Unavailable,
            ManagedHlsError::DebridDown { retry_after: Duration::ZERO },
        ];
        for code in managed.iter().map(|e| e.code()).chain(["debrid_down", "debrid_slow"]) {
            let neutral = neutral_code(code).unwrap_or_else(|| panic!("{code} has no neutral alias"));
            assert!(neutral.starts_with("source_"), "{code} -> {neutral}");
            assert!(!neutral.contains("torbox") && !neutral.contains("debrid"), "{code} -> {neutral}");
        }
        assert_eq!(neutral_code("torbox_authentication_failed"), Some("source_auth_refused"));
        assert_eq!(neutral_code("torbox_down"), neutral_code("debrid_down"), "one outage, one alias");
        assert_eq!(neutral_code("managed_prepare_timeout"), None);
        assert_eq!(neutral_code("source_unavailable"), None);
    }

    // The display names are the store modules' own, so they exist only with the debrid services.
    #[cfg(feature = "debrid")]
    #[test]
    fn a_body_gains_the_display_name_and_the_neutral_error_beside_the_old_fields() {
        for service in DEBRID_SERVICES {
            let mut body = json!({"error": "store_unavailable", "service": service.as_str()});
            name_provider(&mut body);
            assert_eq!(
                body,
                json!({"error": "store_unavailable", "service": service.as_str(), "serviceName": service.display_name()})
            );
        }
        assert_eq!(DebridService::RealDebrid.display_name(), "Real-Debrid");

        let mut down = json!({"error": "debrid_down", "service": "torbox", "reason": "timeout"});
        name_provider(&mut down);
        assert_eq!(
            down,
            json!({
                "error": "debrid_down", "errorNeutral": "source_service_down",
                "service": "torbox", "serviceName": "TorBox", "reason": "timeout"
            })
        );

        let mut plain = json!({"error": "scout_busy", "detail": "list_build_limit"});
        name_provider(&mut plain);
        assert_eq!(plain, json!({"error": "scout_busy", "detail": "list_build_limit"}), "nothing to name");
    }
}
