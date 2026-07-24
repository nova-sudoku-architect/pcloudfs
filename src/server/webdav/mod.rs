use std::sync::Arc;

use axum::{
    body::Body,
    extract::{Path, State},
    http::{Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
    Router,
};
use bytes::Bytes;
use hyper::header;
use tower_http::cors::CorsLayer;

use crate::storage::engine::StorageEngine;

/// WebDAV server state
#[derive(Clone)]
pub struct WebDAVState {
    pub engine: Arc<StorageEngine>,
}



/// Build the WebDAV router
pub fn build_router(engine: Arc<StorageEngine>) -> Router {
    let state = WebDAVState { engine };

    Router::new()
        .route("/*path", any(webdav_handler))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

/// Universal WebDAV handler
async fn webdav_handler(
    State(state): State<WebDAVState>,
    method: Method,
    Path(path): Path<String>,
    body: Bytes,
) -> Response {
    tracing::debug!("WebDAV {} /{}", method, path);

    // Match known HTTP methods + WebDAV extensions
    let method_str = method.as_str();
    match method_str {
        "OPTIONS" => {
            Response::builder()
                .header("DAV", "1, 2")
                .header(
                    "Allow",
                    "OPTIONS, GET, HEAD, PUT, DELETE, PROPFIND, MKCOL, COPY, MOVE",
                )
                .status(StatusCode::OK)
                .body(Body::empty())
                .unwrap()
        }
        "PROPFIND" => handle_propfind(State(state), &path).await,
        "MKCOL" => handle_mkcol(State(state), &path).await,
        "GET" | "HEAD" => handle_get(State(state), &path, method).await,
        "PUT" => handle_put(State(state), &path, body).await,
        "DELETE" => handle_delete(State(state), &path).await,
        "COPY" => handle_copy(State(state), &path, "").await,
        "MOVE" => handle_move(State(state), &path, "").await,
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

/// WebDAV PROPFIND — list bucket or objects with prefix
async fn handle_propfind(State(state): State<WebDAVState>, path: &str) -> Response {
    let parts: Vec<&str> = path.splitn(2, '/').collect();
    let (bucket, prefix) = if parts.len() == 1 {
        (parts[0], "")
    } else {
        (parts[0], parts[1])
    };

    // Empty path or root → list buckets
    if path.is_empty() {
        return match state.engine.list_all_buckets().await {
            Ok(buckets) => {
                let entries: Vec<(String, &str, &str, &str)> = buckets
                    .iter()
                    .map(|b| (format!("/{}", b.name), "httpd/unix-directory", "0", b.created_at.as_str()))
                    .collect();
                let refs: Vec<(&str, &str, &str, &str)> = entries
                    .iter()
                    .map(|(a, b, c, d)| (a.as_str(), *b, *c, *d))
                    .collect();
                let xml = webdav_multi_status(&refs);
                Response::builder()
                    .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
                    .header("DAV", "1")
                    .body(Body::from(xml))
                    .unwrap()
            }
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        };
    }

    // List objects in bucket with prefix
    match state.engine.list_objects(bucket, Some(prefix), 1000).await {
        Ok(objects) => {
            let mut entries: Vec<String> = Vec::new();
            let mut content_types: Vec<&str> = Vec::new();
            let mut sizes: Vec<&str> = Vec::new();
            let mut mods: Vec<&str> = Vec::new();
            let mut mod_owned: Vec<String> = Vec::new();

            // Add the parent directory entry
            entries.push(format!("/{}", path));
            content_types.push("httpd/unix-directory");
            sizes.push("0");
            mod_owned.push(String::new());
            mods.push("");

            for obj in &objects {
                entries.push(format!("/{}/{}", bucket, obj.key));
                content_types.push("application/octet-stream");
                let _s = obj.size.to_string();
                mod_owned.push(obj.last_modified.clone());
            }

            // Rebuild mod references after collecting owned strings
            let mut mod_refs: Vec<&str> = Vec::new();
            for m in &mod_owned {
                mod_refs.push(m.as_str());
            }

            let mut all_entries: Vec<(&str, &str, &str, &str)> = Vec::new();
            for i in 0..entries.len() {
                all_entries.push((
                    entries[i].as_str(),
                    content_types[i],
                    sizes[i],
                    mod_refs[i],
                ));
            }

            let xml = webdav_multi_status(&all_entries);
            Response::builder()
                .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
                .header("DAV", "1")
                .body(Body::from(xml))
                .unwrap()
        }
        Err(_) => {
            let xml = webdav_multi_status(&[]);
            Response::builder()
                .header(header::CONTENT_TYPE, "application/xml; charset=utf-8")
                .body(Body::from(xml))
                .unwrap()
        }
    }
}

/// WebDAV MKCOL — create bucket
async fn handle_mkcol(State(state): State<WebDAVState>, path: &str) -> Response {
    match state.engine.create_bucket(path).await {
        Ok(_) => StatusCode::CREATED.into_response(),
        Err(_) => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

/// WebDAV GET — download object
async fn handle_get(State(state): State<WebDAVState>, path: &str, method: Method) -> Response {
    let parts: Vec<&str> = path.splitn(2, '/').collect();
    if parts.len() < 2 {
        return StatusCode::NOT_FOUND.into_response();
    }

    match state.engine.get_object(parts[0], parts[1]).await {
        Ok(data) => {
            let content_type =
                mime_guess::from_path(parts[1]).first_or_octet_stream().to_string();
            let builder = Response::builder()
                .header(header::CONTENT_TYPE, content_type)
                .header(header::CONTENT_LENGTH, data.len().to_string());

            if method == Method::HEAD {
                builder.body(Body::empty()).unwrap()
            } else {
                builder.body(Body::from(data)).unwrap()
            }
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// WebDAV PUT — upload object
async fn handle_put(State(state): State<WebDAVState>, path: &str, data: Bytes) -> Response {
    let parts: Vec<&str> = path.splitn(2, '/').collect();
    if parts.len() < 2 {
        return StatusCode::BAD_REQUEST.into_response();
    }

    // Auto-create bucket if it doesn't exist
    if !state.engine.bucket_exists(parts[0]).await.unwrap_or(false) {
        if let Err(_) = state.engine.create_bucket(parts[0]).await {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
    }

    match state.engine.put_object(parts[0], parts[1], &data).await {
        Ok(_) => StatusCode::CREATED.into_response(),
        Err(e) => {
            tracing::error!("WebDAV PUT error: {}", e);
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// WebDAV DELETE — delete object or bucket
async fn handle_delete(State(state): State<WebDAVState>, path: &str) -> Response {
    let parts: Vec<&str> = path.splitn(2, '/').collect();

    if parts.len() == 2 && !parts[1].is_empty() {
        match state.engine.delete_object(parts[0], parts[1]).await {
            Ok(_) => StatusCode::NO_CONTENT.into_response(),
            Err(_) => StatusCode::NO_CONTENT.into_response(),
        }
    } else {
        match state.engine.delete_bucket(parts[0]).await {
            Ok(_) => StatusCode::NO_CONTENT.into_response(),
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }
}

/// WebDAV COPY — copy object within storage
async fn handle_copy(State(state): State<WebDAVState>, source: &str, _dest: &str) -> Response {
    let src_parts: Vec<&str> = source.splitn(2, '/').collect();
    if src_parts.len() < 2 {
        return StatusCode::BAD_REQUEST.into_response();
    }

    match state.engine.get_object(src_parts[0], src_parts[1]).await {
        Ok(data) => match state
            .engine
            .put_object(src_parts[0], &format!("{}_copy", src_parts[1]), &data)
            .await
        {
            Ok(_) => StatusCode::CREATED.into_response(),
            Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        },
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// WebDAV MOVE — move/rename object (copy + delete)
async fn handle_move(State(state): State<WebDAVState>, source: &str, _dest: &str) -> Response {
    let src_parts: Vec<&str> = source.splitn(2, '/').collect();
    if src_parts.len() < 2 {
        return StatusCode::BAD_REQUEST.into_response();
    }

    match state.engine.get_object(src_parts[0], src_parts[1]).await {
        Ok(data) => {
            let dest_key = format!("{}_moved", src_parts[1]);
            match state
                .engine
                .put_object(src_parts[0], &dest_key, &data)
                .await
            {
                Ok(_) => {
                    let _ = state.engine.delete_object(src_parts[0], src_parts[1]).await;
                    StatusCode::NO_CONTENT.into_response()
                }
                Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            }
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Build WebDAV multistatus XML response
fn webdav_multi_status(entries: &[(&str, &str, &str, &str)]) -> String {
    let entries_xml: String = entries
        .iter()
        .map(|(href, content_type, size, modified)| {
            let display_name = href.rsplit('/').next().unwrap_or("");
            format!(
                r#"<D:response>
    <D:href>{}</D:href>
    <D:propstat>
        <D:prop>
            <D:displayname>{}</D:displayname>
            <D:getcontenttype>{}</D:getcontenttype>
            <D:getcontentlength>{}</D:getcontentlength>
            <D:getlastmodified>{}</D:getlastmodified>
            <D:resourcetype>{}</D:resourcetype>
        </D:prop>
        <D:status>HTTP/1.1 200 OK</D:status>
    </D:propstat>
</D:response>"#,
                href,
                display_name,
                content_type,
                size,
                modified,
                if *content_type == "httpd/unix-directory" {
                    "<D:collection/>".to_string()
                } else {
                    String::new()
                }
            )
        })
        .collect();

    format!(
        r#"<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:">
{}
</D:multistatus>"#,
        entries_xml
    )
}
