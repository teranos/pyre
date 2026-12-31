//! HTTP endpoint handlers for the Python plugin
//!
//! Implements handlers for /execute, /evaluate, /pip/*, /version, /modules endpoints.

use crate::atsstore::SharedAtsStoreClient;
use crate::fetchstore::SharedFetchClient;
use crate::schedulestore::SharedScheduleClient;
use crate::engine::{ExecutionConfig, ExecutionResult, PythonEngine};
use crate::proto::{HttpHeader, HttpResponse};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tonic::Status;

use crate::config::PluginConfig;

/// Default Python modules to check for availability
pub(crate) const DEFAULT_MODULES: &[&str] = &["numpy", "pandas", "requests", "json", "os", "sys"];

/// Internal plugin state - shared with service module
pub(crate) struct PluginState {
    pub config: Option<PluginConfig>,
    pub engine: PythonEngine,
    pub initialized: bool,
    /// Default modules to check (can be overridden via plugin config)
    pub default_modules: Vec<String>,
    /// ATSStore client for attestation creation from Python
    pub ats_client: SharedAtsStoreClient,
    /// Schedule client for pause/resume/delete from Python
    pub schedule_client: SharedScheduleClient,
    /// Fetch client for HTTP fetching from Python
    pub fetch_client: SharedFetchClient,
    /// Dynamically discovered handlers: handler_name -> Python code
    pub discovered_handlers: HashMap<String, String>,
    /// The @llm function the node's LLM calls go to: (handler, function).
    /// None when no discovered handler declares one.
    pub llm_handler: Option<(String, String)>,
    /// The @rooms function the node's room calls go to: (handler, function).
    /// None when no discovered handler declares one.
    pub rooms_handler: Option<(String, String)>,
    /// The @route functions: each route, with the handler that declares it.
    pub routes: Vec<(crate::engine::RouteInfo, String)>,
    /// Holds the Sentry client open. None until a DSN arrives in config.
    pub telemetry: Option<sacred_error::report::Reporter>,
}

/// 「[Sonnet 5.5] Run Python on a thread of the blocking pool. Python holds its thread for as」
/// 「[Sonnet 5.5] long as it runs, and a runtime worker held that long cannot answer Health.」
pub(crate) async fn off_the_workers<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| Status::internal(format!("the execution did not finish: {e}")))
}

/// Handler context providing access to plugin state
pub struct HandlerContext {
    pub(crate) state: Arc<RwLock<PluginState>>,
}

impl HandlerContext {
    pub fn new(state: Arc<RwLock<PluginState>>) -> Self {
        Self { state }
    }

    /// Get Python version for health checks
    pub fn python_version(&self) -> String {
        let state = self.state.read();
        state.engine.python_version()
    }

    /// Handle POST /execute - Execute Python code
    pub async fn handle_execute(&self, body: serde_json::Value) -> Result<HttpResponse, Status> {
        #[derive(Deserialize)]
        struct ExecuteRequest {
            content: String,
            #[serde(default)]
            timeout_secs: Option<u64>,
            #[serde(default)]
            capture_variables: Option<bool>,
            #[serde(default)]
            python_paths: Option<Vec<String>>,
            /// Canvas glyph ID — when set, attest() defaults actor to "glyph:{id}"
            #[serde(default)]
            glyph_id: Option<String>,
            /// Upstream attestation JSON — injected as Python `upstream` dict when present
            #[serde(default)]
            upstream_attestation: Option<serde_json::Value>,
        }

        let req: ExecuteRequest = serde_json::from_value(body)
            .map_err(|e| Status::invalid_argument(format!("Invalid request: {}", e)))?;

        if req.content.is_empty() {
            return Err(Status::invalid_argument("Missing 'content' field"));
        }

        let config = ExecutionConfig {
            timeout_secs: req.timeout_secs.unwrap_or(30),
            capture_variables: req.capture_variables.unwrap_or(false),
            python_paths: req.python_paths.unwrap_or_default(),
            ..Default::default()
        };

        let shared = self.state.clone();
        let result = off_the_workers(move || {
            // 「[Sonnet 5.5] Set glyph ID for actor convention: attest() defaults actor to」
            // 「[Sonnet 5.5] "glyph:{id}". It is thread-local, so it is set on the thread」
            // 「[Sonnet 5.5] that runs the code.」
            if let Some(ref glyph_id) = req.glyph_id {
                crate::atsstore::set_current_glyph_id(Some(glyph_id.clone()));
            }

            let state = shared.read();
            // A decorated script needs its decorators defined before it runs.
            // Without this the gRPC path prepared them and this one did not,
            // and the same file behaved differently depending on the door.
            let result = state.engine.prepared(&req.content).map(|content| {
                state.engine.execute_with_ats(
                    &content,
                    &config,
                    Some(state.ats_client.clone()),
                    req.upstream_attestation.as_ref(),
                )
            });

            // 「[Sonnet 5.5] Clear glyph ID after execution」
            crate::atsstore::set_current_glyph_id(None);
            result
        })
        .await?
        .map_err(Status::internal)?;

        execution_result_to_response(result).map_err(|e| *e)
    }

    /// Handle POST /evaluate - Evaluate a Python expression
    pub async fn handle_evaluate(&self, body: serde_json::Value) -> Result<HttpResponse, Status> {
        #[derive(Deserialize)]
        struct EvaluateRequest {
            expr: String,
        }

        let req: EvaluateRequest = serde_json::from_value(body)
            .map_err(|e| Status::invalid_argument(format!("Invalid request: {}", e)))?;

        if req.expr.is_empty() {
            return Err(Status::invalid_argument("Missing 'expr' field"));
        }

        let shared = self.state.clone();
        let result = off_the_workers(move || {
            let state = shared.read();
            state
                .engine
                .evaluate_with_ats(&req.expr, Some(state.ats_client.clone()))
        })
        .await?;

        execution_result_to_response(result).map_err(|e| *e)
    }

    /// Handle POST /execute-file - Execute a Python file
    pub async fn handle_execute_file(
        &self,
        body: serde_json::Value,
    ) -> Result<HttpResponse, Status> {
        #[derive(Deserialize)]
        struct ExecuteFileRequest {
            path: String,
            #[serde(default)]
            timeout_secs: Option<u64>,
            #[serde(default)]
            capture_variables: Option<bool>,
        }

        let req: ExecuteFileRequest = serde_json::from_value(body)
            .map_err(|e| Status::invalid_argument(format!("Invalid request: {}", e)))?;

        if req.path.is_empty() {
            return Err(Status::invalid_argument("Missing 'path' field"));
        }

        let config = ExecutionConfig {
            timeout_secs: req.timeout_secs.unwrap_or(30),
            capture_variables: req.capture_variables.unwrap_or(false),
            ..Default::default()
        };

        let shared = self.state.clone();
        let result = off_the_workers(move || {
            let state = shared.read();
            state
                .engine
                .execute_file_with_ats(&req.path, &config, Some(state.ats_client.clone()))
        })
        .await?;

        execution_result_to_response(result).map_err(|e| *e)
    }

    /// Handle POST /pip/install - Install a Python package
    pub async fn handle_pip_install(
        &self,
        body: serde_json::Value,
    ) -> Result<HttpResponse, Status> {
        #[derive(Deserialize)]
        struct PipInstallRequest {
            package: String,
        }

        let req: PipInstallRequest = serde_json::from_value(body)
            .map_err(|e| Status::invalid_argument(format!("Invalid request: {}", e)))?;

        if req.package.is_empty() {
            return Err(Status::invalid_argument("Missing 'package' field"));
        }

        let shared = self.state.clone();
        let result = off_the_workers(move || shared.read().engine.pip_install(&req.package)).await?;

        execution_result_to_response(result).map_err(|e| *e)
    }

    /// Handle GET /pip/check - Check if a module is available
    pub async fn handle_pip_check(&self, body: serde_json::Value) -> Result<HttpResponse, Status> {
        #[derive(Deserialize)]
        struct PipCheckRequest {
            module: String,
        }

        let req: PipCheckRequest = serde_json::from_value(body)
            .map_err(|e| Status::invalid_argument(format!("Invalid request: {}", e)))?;

        if req.module.is_empty() {
            return Err(Status::invalid_argument("Missing 'module' field"));
        }

        let available = {
            let state = self.state.read();
            state.engine.check_module(&req.module)
        };

        #[derive(Serialize)]
        struct PipCheckResponse {
            module: String,
            available: bool,
        }

        let response = PipCheckResponse {
            module: req.module,
            available,
        };

        json_response(200, &response)
    }

    /// Handle GET /version - Get Python version info
    pub async fn handle_version(&self) -> Result<HttpResponse, Status> {
        #[derive(Serialize)]
        struct VersionResponse {
            python_version: String,
            plugin_version: String,
        }

        let response = VersionResponse {
            python_version: self.python_version(),
            plugin_version: crate::version::version().to_string(),
        };

        json_response(200, &response)
    }

    /// Handle GET /modules - Check availability of common modules
    pub async fn handle_modules(&self, body: serde_json::Value) -> Result<HttpResponse, Status> {
        #[derive(Deserialize, Default)]
        struct ModulesRequest {
            #[serde(default)]
            modules: Option<Vec<String>>,
        }

        let req: ModulesRequest = serde_json::from_value(body).unwrap_or_default();

        let state = self.state.read();

        // Use modules from request, fall back to configured default modules
        let modules_to_check: Vec<String> =
            req.modules.unwrap_or_else(|| state.default_modules.clone());

        let mut available = HashMap::new();

        for module in modules_to_check {
            available.insert(module.clone(), state.engine.check_module(&module));
        }

        #[derive(Serialize)]
        struct ModulesResponse {
            modules: HashMap<String, bool>,
        }

        let response = ModulesResponse { modules: available };

        json_response(200, &response)
    }
}

/// Convert ExecutionResult to HttpResponse
fn execution_result_to_response(result: ExecutionResult) -> Result<HttpResponse, Box<Status>> {
    #[derive(Serialize)]
    struct ExecutionResponse {
        success: bool,
        stdout: String,
        stderr: String,
        result: Option<serde_json::Value>,
        error: Option<String>,
        duration_ms: u64,
        #[serde(skip_serializing_if = "HashMap::is_empty")]
        variables: HashMap<String, String>,
    }

    let response = ExecutionResponse {
        success: result.success,
        stdout: result.stdout,
        stderr: result.stderr,
        result: result.result,
        error: result.error,
        duration_ms: result.duration_ms,
        variables: result.variables,
    };

    let status_code = if result.success { 200 } else { 400 };
    json_response(status_code, &response).map_err(Box::new)
}

/// Create a JSON HTTP response
#[allow(clippy::result_large_err)]
fn json_response<T: Serialize>(status_code: i32, data: &T) -> Result<HttpResponse, Status> {
    let body = serde_json::to_vec(data)
        .map_err(|e| Status::internal(format!("Failed to serialize response: {}", e)))?;

    Ok(HttpResponse {
        status_code,
        headers: vec![HttpHeader {
            name: "Content-Type".to_string(),
            values: vec!["application/json".to_string()],
        }],
        body,
    })
}
